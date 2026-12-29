import os
import json
import sqlite3
import threading
from io import BytesIO
from datetime import datetime
from typing import Optional
from contextlib import asynccontextmanager

import pandas as pd
import paho.mqtt.client as mqtt
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse

# ==========================================
# 1. CONFIGURATION
# ==========================================
MQTT_BROKER = "broker.hivemq.com"   # host name only, same broker as sketch.ino
MQTT_PORT   = 1883
TOPIC_SUB   = "iwmms/tarkwa_01/#"
DB_FILE     = "iwmms_data.db"

last_fault = {}        # device_id -> last fault code seen
last_telemetry = None  # shown on /health

# ==========================================
# 2. SQLITE DATABASE SETUP
# ==========================================
def get_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS telemetry_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            device_id TEXT,
            src_pct REAL,
            dst_pct REAL,
            src_liters REAL,
            dst_liters REAL,
            flow_lpm REAL,
            total_liters REAL,
            pump_on INTEGER,
            mode TEXT,
            fault_code TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS alerts_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            device_id TEXT,
            fault_code TEXT,
            severity TEXT
        )
    """)
    conn.commit()
    conn.close()

# ==========================================
# 3. BACKGROUND MQTT AUTO-LOGGER
# ==========================================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print("[MQTT LOGGER] Connected & listening to", TOPIC_SUB)
        client.subscribe(TOPIC_SUB)

def add_alert(cur, when, device, code, severity):
    cur.execute("""
        INSERT INTO alerts_logs (timestamp, device_id, fault_code, severity)
        VALUES (?, ?, ?, ?)
    """, (when, device, code, severity))

def on_message(client, userdata, msg):
    global last_telemetry
    if msg.topic.endswith("/cmd"):
        return
    try:
        payload = json.loads(msg.payload.decode())
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        device = payload.get("device_id", "iwmms_tarkwa_01")
        conn = get_db()
        cur = conn.cursor()

        if msg.topic.endswith("/telemetry"):
            last_telemetry = now_str
            fault = payload.get("fault", "OK")
            cur.execute("""
                INSERT INTO telemetry_logs
                (timestamp, device_id, src_pct, dst_pct, src_liters, dst_liters, flow_lpm, total_liters, pump_on, mode, fault_code)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                now_str,
                device,
                payload.get("src_pct", 0),
                payload.get("dst_pct", 0),
                payload.get("src_liters", 0),
                payload.get("dst_liters", 0),
                payload.get("flow_lpm", 0),
                payload.get("total_l", 0),
                1 if payload.get("pump_on") else 0,
                payload.get("mode", "AUTO"),
                fault
            ))
            # The ESP32 reports faults inside telemetry, so log each change here
            if fault != "OK" and last_fault.get(device) != fault:
                add_alert(cur, now_str, device, fault, "WARNING")
            last_fault[device] = fault
        elif msg.topic.endswith("/alerts"):
            add_alert(cur, now_str, device,
                      payload.get("code", "UNKNOWN"),
                      payload.get("severity", "WARNING"))

        conn.commit()
        conn.close()
    except Exception as e:
        print("[MQTT LOGGER ERROR]", e)

def start_mqtt_worker():
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)  # paho-mqtt 2.x
    except AttributeError:
        client = mqtt.Client()                                  # paho-mqtt 1.x
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_forever(retry_first_connection=True)

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    t = threading.Thread(target=start_mqtt_worker, daemon=True)
    t.start()
    yield

app = FastAPI(title="IWMMS 24/7 Logger & Report Query Server", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ==========================================
# 4. WEB UI & QUERY ENDPOINTS
# ==========================================
@app.get("/")
def serve_dashboard():
    return FileResponse("dashboard.html")

@app.get("/health")
def health_check():
    return {"status": "online", "timestamp": datetime.now().isoformat(),
            "last_telemetry": last_telemetry}

def build_filtered_dataframe(
    report_type: str,
    start_ts: Optional[str],
    end_ts: Optional[str],
    pump_filter: str,
    fault_only: bool
) -> pd.DataFrame:
    conn = get_db()

    if report_type == "alerts":
        query = "SELECT id, timestamp, device_id, fault_code, severity FROM alerts_logs WHERE 1=1"
        params = []
        if start_ts:
            query += " AND timestamp >= ?"
            params.append(start_ts.replace("T", " "))
        if end_ts:
            query += " AND timestamp <= ?"
            params.append(end_ts.replace("T", " "))
        query += " ORDER BY id DESC"
        df = pd.read_sql_query(query, conn, params=params)
        conn.close()
        return df

    query = "SELECT * FROM telemetry_logs WHERE 1=1"
    params = []

    if start_ts:
        query += " AND timestamp >= ?"
        params.append(start_ts.replace("T", " "))
    if end_ts:
        query += " AND timestamp <= ?"
        params.append(end_ts.replace("T", " "))
    if pump_filter == "ON" or report_type == "pump_runs":
        query += " AND pump_on = 1"
    elif pump_filter == "OFF":
        query += " AND pump_on = 0"
    if fault_only:
        query += " AND fault_code != 'OK'"

    query += " ORDER BY id DESC"
    df = pd.read_sql_query(query, conn, params=params)
    conn.close()

    if report_type == "summary" and not df.empty:
        df["hour"] = df["timestamp"].str.slice(0, 13) + ":00"
        summary = df.groupby("hour").agg(
            samples=("id", "count"),
            avg_src_pct=("src_pct", "mean"),
            avg_dst_pct=("dst_pct", "mean"),
            avg_flow_lpm=("flow_lpm", "mean"),
            max_total_liters=("total_liters", "max"),
            pump_active_samples=("pump_on", "sum"),
            fault_count=("fault_code", lambda s: (s != "OK").sum())
        ).reset_index().round(2)
        return summary

    return df

@app.get("/api/query")
def query_records(
    report_type: str = Query("telemetry"),
    start_ts: Optional[str] = Query(None),
    end_ts: Optional[str] = Query(None),
    pump_filter: str = Query("ALL"),
    fault_only: bool = Query(False),
    limit: int = Query(15)
):
    df = build_filtered_dataframe(report_type, start_ts, end_ts, pump_filter, fault_only)
    return {
        "total_matching": len(df),
        "preview": df.head(limit).to_dict(orient="records")
    }

@app.get("/api/export")
def export_report(
    format: str = Query("xlsx"),
    report_type: str = Query("telemetry"),
    start_ts: Optional[str] = Query(None),
    end_ts: Optional[str] = Query(None),
    pump_filter: str = Query("ALL"),
    fault_only: bool = Query(False)
):
    df = build_filtered_dataframe(report_type, start_ts, end_ts, pump_filter, fault_only)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"iwmms_{report_type}_{stamp}.{format}"

    buf = BytesIO()
    if format == "csv":
        df.to_csv(buf, index=False)
        media_type = "text/csv"
    else:
        with pd.ExcelWriter(buf, engine="openpyxl") as writer:
            df.to_excel(writer, index=False, sheet_name="IWMMS_Report")
        media_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

    buf.seek(0)
    return StreamingResponse(
        buf,
        media_type=media_type,
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
