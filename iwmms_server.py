"""IWMMS FastAPI backend, MQTT relay, telemetry logger and report service.

The ESP32 firmware in this release does not publish command acknowledgements.
The API therefore reports broker delivery only; it never claims that a command
was executed by the controller.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import queue
import secrets
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any, Optional

import pandas as pd
import paho.mqtt.client as mqtt
from fastapi import Body, Depends, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE = Path(__file__).resolve().parent
MQTT_HOST = os.getenv("MQTT_HOST", "").strip()
MQTT_PORT = int(os.getenv("MQTT_PORT", "8883"))
MQTT_USER = os.getenv("MQTT_USER", "")
MQTT_PASS = os.getenv("MQTT_PASS", "")
APP_PASSWORD = os.getenv("APP_PASSWORD", "")
DEVICE_TOKEN = os.getenv("DEVICE_TOKEN", "")
TOPIC_ROOT = os.getenv("MQTT_TOPIC_ROOT", "iwmms/demo_01").strip("/") or "iwmms/demo_01"
TOPIC_SUB = f"{TOPIC_ROOT}/#"
TOPIC_CMD = f"{TOPIC_ROOT}/cmd"
DB_FILE = os.getenv("DB_FILE", str(BASE / "iwmms_data.db"))
MQTT_CONNECT_TIMEOUT = float(os.getenv("MQTT_CONNECT_TIMEOUT", "5"))

mqtt_up = False
mqtt_client: Optional[mqtt.Client] = None
mqtt_error: Optional[str] = None
subscribers: set[queue.Queue] = set()
subscriber_lock = threading.Lock()
state_lock = threading.Lock()
latest_telemetry: dict[str, Any] = {}
last_saved: dict[str, tuple[float, tuple[Any, ...]]] = {}

security = HTTPBasic(auto_error=True)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def timestamp() -> str:
    return utc_now().isoformat(timespec="seconds")


def login(credentials: HTTPBasicCredentials = Depends(security)) -> str:
    if not APP_PASSWORD:
        raise HTTPException(503, "APP_PASSWORD is not configured")
    supplied = credentials.password.encode("utf-8")
    expected = APP_PASSWORD.encode("utf-8")
    if not credentials.username or not secrets.compare_digest(supplied, expected):
        raise HTTPException(401, "Invalid application credentials", headers={"WWW-Authenticate": "Basic"})
    return credentials.username


def get_db() -> sqlite3.Connection:
    path = Path(DB_FILE).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@contextmanager
def db_session():
    conn = get_db()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    with db_session() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS telemetry_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                device_id TEXT NOT NULL,
                src_pct REAL, dst_pct REAL, src_liters REAL, dst_liters REAL,
                flow_lpm REAL, total_liters REAL, pump_on INTEGER NOT NULL,
                mode TEXT, fault_code TEXT, twin_mode INTEGER, demo INTEGER,
                estop INTEGER, fault_source TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_telemetry_timestamp ON telemetry_logs(timestamp);
            CREATE INDEX IF NOT EXISTS idx_telemetry_device ON telemetry_logs(device_id, timestamp);
            CREATE TABLE IF NOT EXISTS alerts_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                device_id TEXT NOT NULL,
                fault_code TEXT NOT NULL,
                severity TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_alerts_timestamp ON alerts_logs(timestamp);
            CREATE TABLE IF NOT EXISTS pump_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                device_id TEXT NOT NULL,
                event TEXT NOT NULL CHECK(event IN ('START','STOP')),
                total_liters REAL
            );
            CREATE INDEX IF NOT EXISTS idx_pump_events_device_time ON pump_events(device_id, timestamp);
            CREATE TABLE IF NOT EXISTS device_state (
                device_id TEXT PRIMARY KEY,
                pump_on INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )


def _number(value: Any, field: str, *, minimum: Optional[float] = None,
            maximum: Optional[float] = None, strictly_positive: bool = False) -> float:
    if isinstance(value, bool):
        raise HTTPException(422, f"{field} must be a number")
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise HTTPException(422, f"{field} must be a number")
    if not math.isfinite(result):
        raise HTTPException(422, f"{field} must be finite")
    if strictly_positive and result <= 0:
        raise HTTPException(422, f"{field} must be greater than zero")
    if minimum is not None and result < minimum:
        raise HTTPException(422, f"{field} must be at least {minimum}")
    if maximum is not None and result > maximum:
        raise HTTPException(422, f"{field} must be no more than {maximum}")
    return result


def _validate_telemetry(payload: dict[str, Any]) -> None:
    device_id = payload.get("device_id")
    if not isinstance(device_id, str) or not device_id.strip() or len(device_id) > 128:
        raise ValueError("telemetry device_id must be a non-empty string of at most 128 characters")
    for field in ("pump_on", "twin_mode", "demo", "estop"):
        if not isinstance(payload.get(field), bool):
            raise ValueError(f"telemetry {field} must be a boolean")
    if payload.get("mode") not in {"AUTO", "MANUAL"}:
        raise ValueError("telemetry mode is invalid")
    if not isinstance(payload.get("fault"), str) or not isinstance(payload.get("fault_source"), str):
        raise ValueError("telemetry fault fields must be strings")

    numeric_fields = {
        "src_pct": (-1, 100),
        "dst_pct": (-1, 100),
        "src_liters": (0, None),
        "dst_liters": (0, None),
        "flow_lpm": (0, None),
        "total_l": (0, None),
    }
    for field, (minimum, maximum) in numeric_fields.items():
        value = payload.get(field)
        if isinstance(value, bool):
            raise ValueError(f"telemetry {field} must be numeric")
        try:
            number = float(value)
        except (TypeError, ValueError):
            raise ValueError(f"telemetry {field} must be numeric")
        if not math.isfinite(number) or number < minimum or (maximum is not None and number > maximum):
            raise ValueError(f"telemetry {field} is outside its valid range")
        payload[field] = number

    config = payload.get("cfg")
    config_fields = {
        "src_h", "src_cap", "dst_h", "dst_cap", "src_min",
        "dst_start", "dst_stop", "pump_lpm", "ppl", "gap",
    }
    if not isinstance(config, dict) or not config_fields.issubset(config):
        raise ValueError("telemetry cfg is missing required settings")
    for field in config_fields:
        value = config[field]
        if isinstance(value, bool):
            raise ValueError(f"telemetry cfg.{field} must be numeric")
        try:
            number = float(value)
        except (TypeError, ValueError):
            raise ValueError(f"telemetry cfg.{field} must be numeric")
        if not math.isfinite(number):
            raise ValueError(f"telemetry cfg.{field} must be finite")
        config[field] = number
    if (config["src_h"] < 1 or config["src_h"] > 400 or
            config["src_cap"] < 1 or config["dst_h"] < 1 or config["dst_h"] > 400 or
            config["dst_cap"] < 1 or config["src_h"] + config["gap"] > 400 or
            config["dst_h"] + config["gap"] > 400 or
            config["pump_lpm"] < 1 or config["pump_lpm"] > 200 or
            config["ppl"] < 1 or config["ppl"] > 2500 or
            config["gap"] < 0 or config["gap"] > 400 or not 0 <= config["src_min"] <= 90 or
            not 0 <= config["dst_start"] < config["dst_stop"] <= 95):
        raise ValueError("telemetry cfg settings are outside their valid ranges")


TEST_COMMANDS = {
    "SET_DRAIN_LPM", "SET_GWCL_LPM", "INSTANT_FILL_SRC",
    "INSTANT_DRAIN_DST", "INJECT_LEAK", "TOGGLE_SOURCE",
}
ALLOWED_COMMANDS = TEST_COMMANDS | {
    "PUMP_ON", "PUMP_OFF", "AUTO", "RESET_FAULT", "UPDATE_CONFIG", "FACTORY_RESET"
}


def validate_command(command: dict[str, Any]) -> dict[str, Any]:
    cmd = command.get("cmd")
    if not isinstance(cmd, str) or cmd not in ALLOWED_COMMANDS:
        raise HTTPException(400, "Unsupported command")
    clean: dict[str, Any] = {"cmd": cmd}
    if cmd == "UPDATE_CONFIG":
        fields = {
            "src_h": ("src_h", 1, 400, True),
            "src_cap": ("src_cap", 1, None, True),
            "dst_h": ("dst_h", 1, 400, True),
            "dst_cap": ("dst_cap", 1, None, True),
            "src_min": ("src_min", 0, 90, False),
            "dst_start": ("dst_start", 0, 95, False),
            "dst_stop": ("dst_stop", 0, 95, False),
            "pump_lpm": ("pump_lpm", 1, 200, True),
            "ppl": ("ppl", 1, 2500, True),
            "gap": ("gap", 0, 400, False),
        }
        for key, (field, low, high, positive) in fields.items():
            if key not in command:
                raise HTTPException(422, f"Missing configuration field: {key}")
            clean[key] = _number(command[key], field, minimum=low, maximum=high, strictly_positive=positive)
        if clean["dst_start"] >= clean["dst_stop"]:
            raise HTTPException(422, "Destination auto-start must be lower than auto-stop")
        if clean["src_h"] + clean["gap"] > 400 or clean["dst_h"] + clean["gap"] > 400:
            raise HTTPException(422, "Tank height plus sensor gap must be no more than 400 cm")
    elif cmd in {"SET_DRAIN_LPM", "SET_GWCL_LPM"}:
        clean["lpm"] = _number(command.get("lpm"), "lpm", minimum=0, maximum=200)
    return clean


# ---------------------------------------------------------------------------
# MQTT ingestion and event persistence
# ---------------------------------------------------------------------------
def on_connect(client, userdata, flags, rc, properties=None):
    global mqtt_up, mqtt_error
    mqtt_up = (rc == 0)
    mqtt_error = None if mqtt_up else f"MQTT connection refused (code {rc})"
    if mqtt_up:
        client.subscribe(TOPIC_SUB, qos=1)
        print(f"[MQTT] Connected; subscribed to {TOPIC_SUB}")


def on_disconnect(client, userdata, rc, properties=None):
    global mqtt_up
    mqtt_up = False
    if rc:
        print(f"[MQTT] Disconnected (code {rc}); reconnect will be attempted")


def _broadcast(payload: dict[str, Any]) -> None:
    with subscriber_lock:
        targets = list(subscribers)
    for q in targets:
        try:
            q.put_nowait(payload)
        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(payload)
            except queue.Empty:
                pass


def _save_telemetry(payload: dict[str, Any]) -> None:
    _validate_telemetry(payload)
    device_id = str(payload.get("device_id") or "unknown_device")[:128]
    pump_on = 1 if payload.get("pump_on") is True else 0
    now = timestamp()
    state_tuple = (pump_on, payload.get("mode"), payload.get("fault"))

    with db_session() as conn:
        prior = conn.execute("SELECT pump_on FROM device_state WHERE device_id=?", (device_id,)).fetchone()
        if prior is None:
            # A first observation of a running pump is a start observation.
            if pump_on:
                conn.execute(
                    "INSERT INTO pump_events(timestamp,device_id,event,total_liters) VALUES(?,?,?,?)",
                    (now, device_id, "START", payload.get("total_l")),
                )
        elif int(prior["pump_on"]) != pump_on:
            event = "START" if pump_on else "STOP"
            conn.execute(
                "INSERT INTO pump_events(timestamp,device_id,event,total_liters) VALUES(?,?,?,?)",
                (now, device_id, event, payload.get("total_l")),
            )
        conn.execute(
            "INSERT INTO device_state(device_id,pump_on,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(device_id) DO UPDATE SET pump_on=excluded.pump_on,updated_at=excluded.updated_at",
            (device_id, pump_on, now),
        )

        previous = last_saved.get(device_id)
        should_save = previous is None or previous[1] != state_tuple or (time.time() - previous[0]) >= 60
        if should_save:
            conn.execute(
                """INSERT INTO telemetry_logs
                (timestamp,device_id,src_pct,dst_pct,src_liters,dst_liters,flow_lpm,total_liters,
                 pump_on,mode,fault_code,twin_mode,demo,estop,fault_source)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    now, device_id, payload.get("src_pct"), payload.get("dst_pct"),
                    payload.get("src_liters"), payload.get("dst_liters"), payload.get("flow_lpm"),
                    payload.get("total_l"), pump_on, payload.get("mode"), payload.get("fault", "OK"),
                    int(bool(payload.get("twin_mode"))), int(bool(payload.get("demo"))),
                    int(bool(payload.get("estop"))), payload.get("fault_source"),
                ),
            )
            last_saved[device_id] = (time.time(), state_tuple)

    with state_lock:
        latest_telemetry.clear()
        latest_telemetry.update(payload)
        latest_telemetry["_received_at"] = now


def _save_alert(payload: dict[str, Any]) -> None:
    with db_session() as conn:
        conn.execute(
            "INSERT INTO alerts_logs(timestamp,device_id,fault_code,severity) VALUES(?,?,?,?)",
            (timestamp(), str(payload.get("device_id") or "unknown_device")[:128],
             str(payload.get("code") or "UNKNOWN")[:80], str(payload.get("severity") or "WARNING")[:32]),
        )


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        if not isinstance(payload, dict):
            return
        if msg.topic.endswith("/telemetry"):
            _save_telemetry(payload)
            _broadcast(payload)
        elif msg.topic.endswith("/alerts"):
            _save_alert(payload)
    except Exception as exc:
        print(f"[MQTT LOGGER ERROR] {type(exc).__name__}: {exc}")


def start_mqtt_worker() -> None:
    global mqtt_client, mqtt_error, mqtt_up
    if not all((MQTT_HOST, MQTT_USER, MQTT_PASS)) or "://" in MQTT_HOST:
        mqtt_error = "MQTT is not configured; MQTT_HOST must be a hostname, not a URL"
        print(f"[MQTT] {mqtt_error}")
        return
    if MQTT_PORT not in (8883, 8884, 8885, 8886, 8887, 8888, 8889, 443):
        print(f"[MQTT] Using custom TLS port {MQTT_PORT}")
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id="iwmms-backend", clean_session=True)
        client.username_pw_set(MQTT_USER, MQTT_PASS)
        client.tls_set()  # Uses system trust store and verifies the broker certificate.
        client.reconnect_delay_set(min_delay=1, max_delay=60)
        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        client.on_message = on_message
        mqtt_client = client
        client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
        client.loop_forever(retry_first_connection=True)
    except Exception as exc:
        mqtt_error = f"MQTT worker stopped: {type(exc).__name__}: {exc}"
        mqtt_up = False
        print(f"[MQTT] {mqtt_error}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    worker = threading.Thread(target=start_mqtt_worker, name="iwmms-mqtt", daemon=True)
    worker.start()
    yield


app = FastAPI(title="IWMMS Monitoring and Reporting API", version="2.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=[], allow_methods=["GET", "POST"], allow_headers=["Authorization", "Content-Type"])


# ---------------------------------------------------------------------------
# Dashboard and API
# ---------------------------------------------------------------------------
@app.get("/", dependencies=[Depends(login)])
def serve_dashboard():
    path = BASE / "dashboard.html"
    if not path.is_file():
        raise HTTPException(500, "dashboard.html is missing from the backend directory")
    return FileResponse(path)


@app.get("/api/config", dependencies=[Depends(login)])
def browser_config():
    with state_lock:
        telemetry = dict(latest_telemetry)
    return {"mqtt_connected": mqtt_up, "topic_root": TOPIC_ROOT,
            "device_seen": bool(telemetry), "demo_mode": telemetry.get("demo"),
            "telemetry_received_at": telemetry.get("_received_at")}


@app.post("/api/command", dependencies=[Depends(login)])
def publish_command(command: dict[str, Any] = Body(...)):
    global mqtt_client
    clean = validate_command(command)
    cmd = clean["cmd"]
    if mqtt_client is None or not mqtt_up:
        raise HTTPException(503, "MQTT broker is not connected; the controller cannot receive this command")
    if len(DEVICE_TOKEN) < 32 or DEVICE_TOKEN in {"CHANGE_ME", "CHANGE_ME_TOKEN"}:
        raise HTTPException(503, "DEVICE_TOKEN must be a unique random value of at least 32 characters")

    with state_lock:
        telemetry = dict(latest_telemetry)
    age = None
    if telemetry.get("_received_at"):
        try:
            age = (utc_now() - datetime.fromisoformat(telemetry["_received_at"])).total_seconds()
        except ValueError:
            age = None

    if cmd in TEST_COMMANDS:
        if telemetry.get("demo") is not True:
            raise HTTPException(409, "Simulation command refused: the latest controller telemetry does not confirm DEMO_MODE is enabled")
        if age is None or age > 30:
            raise HTTPException(409, "Simulation command refused: controller telemetry is missing or stale")
        if cmd != "TOGGLE_SOURCE" and telemetry.get("twin_mode") is not True:
            raise HTTPException(409, "Simulation command refused: the Digital Twin is not active")
    if cmd in {"PUMP_ON", "AUTO"}:
        if age is None or age > 30:
            raise HTTPException(409, "Pump start/automatic mode refused: fresh controller telemetry is required")
        if telemetry.get("estop"):
            raise HTTPException(409, "Pump start/automatic mode refused: emergency stop is active")
        if telemetry.get("fault") not in (None, "OK", "LOW_SOURCE"):
            raise HTTPException(409, f"Pump start/automatic mode refused: controller reports fault {telemetry.get('fault')}")
        if telemetry.get("src_pct", -1) < 0 or telemetry.get("dst_pct", -1) < 0:
            raise HTTPException(409, "Pump start/automatic mode refused: a tank sensor reading is invalid")
        cfg = telemetry.get("cfg") or {}
        if cmd == "PUMP_ON" and telemetry.get("src_pct", -1) <= cfg.get("src_min", 15):
            raise HTTPException(409, "Pump start refused: source tank is at or below its configured minimum")
        if cmd == "PUMP_ON" and telemetry.get("dst_pct", 101) >= cfg.get("dst_stop", 90):
            raise HTTPException(409, "Pump start refused: destination tank is at or above its configured stop level")
    if cmd == "RESET_FAULT":
        if age is None or age > 30:
            raise HTTPException(409, "Fault reset refused: fresh controller telemetry is required")
        if telemetry.get("estop"):
            raise HTTPException(409, "Release the physical emergency stop before clearing the fault")

    payload = dict(clean)
    payload["token"] = DEVICE_TOKEN
    try:
        info = mqtt_client.publish(TOPIC_CMD, json.dumps(payload, separators=(",", ":")), qos=1, retain=False)
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(502, f"MQTT publish failed: {exc}")
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        raise HTTPException(502, f"MQTT publish failed with code {info.rc}")
    try:
        info.wait_for_publish(timeout=MQTT_CONNECT_TIMEOUT)
    except RuntimeError as exc:
        raise HTTPException(502, f"MQTT publish did not complete: {exc}")
    if not info.is_published():
        raise HTTPException(504, "Command was queued locally but broker delivery was not confirmed before timeout")
    # This firmware release has no command-acknowledgement topic. Do not claim execution.
    return {"status": "broker_accepted", "command": cmd,
            "message": "The MQTT broker accepted the command. The current firmware does not acknowledge execution, so controller action is unconfirmed."}


@app.get("/api/live", dependencies=[Depends(login)])
async def live_telemetry():
    async def stream():
        q: queue.Queue = queue.Queue(maxsize=5)
        with subscriber_lock:
            subscribers.add(q)
        idle_ticks = 0
        try:
            while True:
                try:
                    data = q.get_nowait()
                    yield "data: " + json.dumps(data, separators=(",", ":")) + "\n\n"
                    idle_ticks = 0
                except queue.Empty:
                    await asyncio.sleep(0.5)
                    idle_ticks += 1
                    if idle_ticks >= 30:
                        idle_ticks = 0
                        yield ": keep-alive\n\n"
        finally:
            with subscriber_lock:
                subscribers.discard(q)
    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/health")
def health_check():
    try:
        with db_session() as conn:
            conn.execute("SELECT 1").fetchone()
        database_ok = True
    except Exception:
        database_ok = False
    return {"status": "ok" if database_ok else "degraded", "auth_configured": bool(APP_PASSWORD),
            "mqtt_configured": bool(MQTT_HOST and MQTT_USER and MQTT_PASS),
            "mqtt_connected": mqtt_up, "database_ok": database_ok,
            "timestamp": timestamp()}


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------
def _normalise_filter(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat(timespec="seconds")
    except ValueError:
        raise HTTPException(422, f"Invalid date/time: {value}")


def _where_dates(start_ts: Optional[str], end_ts: Optional[str]) -> tuple[str, list[str]]:
    clauses, params = [], []
    start = _normalise_filter(start_ts)
    end = _normalise_filter(end_ts)
    if start:
        clauses.append("timestamp >= ?")
        params.append(start)
    if end:
        clauses.append("timestamp <= ?")
        params.append(end)
    if start and end and start > end:
        raise HTTPException(422, "Start date/time must not be later than end date/time")
    return (" AND " + " AND ".join(clauses) if clauses else ""), params


def _pump_runs(start_ts: Optional[str], end_ts: Optional[str]) -> pd.DataFrame:
    # Read preceding START events as well, so a run that began before the
    # selected date range but stopped inside it is still represented.
    start_bound = _normalise_filter(start_ts)
    end_bound = _normalise_filter(end_ts)
    if start_bound and end_bound and start_bound > end_bound:
        raise HTTPException(422, "Start date/time must not be later than end date/time")
    with db_session() as conn:
        events = conn.execute(
            "SELECT timestamp,device_id,event,total_liters FROM pump_events "
            "ORDER BY device_id,timestamp,id"
        ).fetchall()
    active: dict[str, sqlite3.Row] = {}
    rows: list[dict[str, Any]] = []
    now = utc_now()
    for event in events:
        device = event["device_id"]
        if event["event"] == "START":
            active[device] = event
        elif device in active:
            start = active.pop(device)
            began = datetime.fromisoformat(start["timestamp"])
            ended = datetime.fromisoformat(event["timestamp"])
            if start_bound and event["timestamp"] < start_bound:
                continue
            if end_bound and start["timestamp"] > end_bound:
                continue
            rows.append({"device_id": device, "start_observed_at": start["timestamp"],
                         "stop_observed_at": event["timestamp"],
                         "duration_minutes": round(max(0, (ended - began).total_seconds()) / 60, 2),
                         "litres_delta": round(max(0, (event["total_liters"] or 0) - (start["total_liters"] or 0)), 2),
                         "status": "STOP OBSERVED"})
    for device, start in active.items():
        if end_bound and start["timestamp"] > end_bound:
            continue
        began = datetime.fromisoformat(start["timestamp"])
        if start_bound and now.isoformat(timespec="seconds") < start_bound:
            continue
        rows.append({"device_id": device, "start_observed_at": start["timestamp"],
                     "stop_observed_at": None,
                     "duration_minutes": round(max(0, (now - began).total_seconds()) / 60, 2),
                     "litres_delta": None, "status": "LAST REPORTED RUNNING; STOP NOT OBSERVED"})
    return pd.DataFrame(rows).sort_values("start_observed_at", ascending=False) if rows else pd.DataFrame(
        columns=["device_id", "start_observed_at", "stop_observed_at", "duration_minutes", "litres_delta", "status"])


def build_report(report_type: str, start_ts: Optional[str], end_ts: Optional[str],
                 pump_filter: str, fault_only: bool) -> pd.DataFrame:
    date_sql, params = _where_dates(start_ts, end_ts)
    if report_type == "alerts":
        with db_session() as conn:
            rows = conn.execute(
                f"SELECT id,timestamp,device_id,fault_code,severity FROM alerts_logs WHERE 1=1{date_sql} ORDER BY timestamp DESC,id DESC",
                params,
            ).fetchall()
        return pd.DataFrame([dict(r) for r in rows])
    if report_type == "pump_runs":
        return _pump_runs(start_ts, end_ts)

    clauses = ["1=1"]
    query_params: list[Any] = []
    if date_sql:
        clauses.append(date_sql.removeprefix(" AND "))
        query_params.extend(params)
    if pump_filter == "ON":
        clauses.append("pump_on=1")
    elif pump_filter == "OFF":
        clauses.append("pump_on=0")
    if fault_only:
        clauses.append("fault_code != 'OK'")
    with db_session() as conn:
        rows = conn.execute(
            "SELECT id,timestamp,device_id,src_pct,dst_pct,src_liters,dst_liters,flow_lpm,total_liters,pump_on,mode,fault_code,twin_mode,demo,estop,fault_source "
            "FROM telemetry_logs WHERE " + " AND ".join(clauses) + " ORDER BY timestamp DESC,id DESC",
            query_params,
        ).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if report_type == "summary" and not df.empty:
        work = df.copy()
        work["hour"] = pd.to_datetime(work["timestamp"], utc=True).dt.floor("h").map(lambda value: value.isoformat(timespec="seconds"))
        summary = work.groupby("hour").agg(
            avg_source_pct=("src_pct", "mean"), avg_destination_pct=("dst_pct", "mean"),
            avg_flow_lpm=("flow_lpm", "mean"), max_total_liters=("total_liters", "max"),
            records=("id", "count"), fault_records=("fault_code", lambda x: int((x != "OK").sum())),
        ).reset_index()
        runs = _pump_runs(start_ts, end_ts)
        minutes_by_hour: dict[str, float] = {}
        for run in runs.to_dict(orient="records"):
            if not run.get("start_observed_at"):
                continue
            start = datetime.fromisoformat(run["start_observed_at"])
            stop = datetime.fromisoformat(run["stop_observed_at"]) if run.get("stop_observed_at") else utc_now()
            start_bound = _normalise_filter(start_ts)
            end_bound = _normalise_filter(end_ts)
            if start_bound:
                start = max(start, datetime.fromisoformat(start_bound))
            if end_bound:
                stop = min(stop, datetime.fromisoformat(end_bound))
            cursor = start
            while cursor < stop:
                hour_start = cursor.replace(minute=0, second=0, microsecond=0)
                next_hour = hour_start + timedelta(hours=1)
                segment_end = min(stop, next_hour)
                key = hour_start.isoformat(timespec="seconds")
                minutes_by_hour[key] = minutes_by_hour.get(key, 0.0) + (segment_end - cursor).total_seconds() / 60
                cursor = segment_end
        summary["observed_pump_minutes"] = summary["hour"].map(lambda h: round(minutes_by_hour.get(h, 0.0), 2))
        return summary.round(2)
    return df


@app.get("/api/query", dependencies=[Depends(login)])
def query_records(report_type: str = Query("telemetry"), start_ts: Optional[str] = Query(None),
                  end_ts: Optional[str] = Query(None), pump_filter: str = Query("ALL"),
                  fault_only: bool = Query(False), limit: int = Query(15)):
    if report_type not in {"telemetry", "summary", "pump_runs", "alerts"}:
        raise HTTPException(400, "Unsupported report_type")
    if pump_filter not in {"ALL", "ON", "OFF"}:
        raise HTTPException(422, "pump_filter must be ALL, ON or OFF")
    if not 1 <= limit <= 500:
        raise HTTPException(422, "limit must be between 1 and 500")
    df = build_report(report_type, start_ts, end_ts, pump_filter, fault_only)
    df = df.astype(object).where(pd.notna(df), None)
    return {"total_matching": len(df), "preview": df.head(limit).to_dict(orient="records")}


@app.get("/api/export", dependencies=[Depends(login)])
def export_report(format: str = Query("xlsx"), report_type: str = Query("telemetry"),
                  start_ts: Optional[str] = Query(None), end_ts: Optional[str] = Query(None),
                  pump_filter: str = Query("ALL"), fault_only: bool = Query(False)):
    if format not in {"csv", "xlsx"}:
        raise HTTPException(400, "format must be csv or xlsx")
    if report_type not in {"telemetry", "summary", "pump_runs", "alerts"}:
        raise HTTPException(400, "Unsupported report_type")
    if pump_filter not in {"ALL", "ON", "OFF"}:
        raise HTTPException(422, "pump_filter must be ALL, ON or OFF")
    df = build_report(report_type, start_ts, end_ts, pump_filter, fault_only)
    stamp = utc_now().strftime("%Y%m%d_%H%M%S")
    filename = f"iwmms_{report_type}_{stamp}.{format}"
    buf = BytesIO()
    if format == "csv":
        df.to_csv(buf, index=False)
        media_type = "text/csv; charset=utf-8"
    else:
        if len(df) > 1_048_575:
            raise HTTPException(413, "Too many rows for Excel; narrow the date range or export CSV")
        with pd.ExcelWriter(buf, engine="openpyxl") as writer:
            df.to_excel(writer, index=False, sheet_name="IWMMS_Report")
        media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    buf.seek(0)
    return StreamingResponse(buf, media_type=media_type,
                             headers={"Content-Disposition": f'attachment; filename="{filename}"'})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
