# IWMMS — Intelligent Water Monitoring & Management System

An industrial-grade, field-configurable IoT water automation, leak detection, and cloud telemetry platform built on **ESP32 (C++)**, **MQTT**, **FastAPI**, **SQLite**, and a responsive **HTML5/JavaScript Control Center**.

## Key Features
- **Dual-Tank Hysteresis Control:** Automated transfer between ground/underground source reservoirs and elevated distribution tanks with configurable start, stop, and dry-run protection floors.
- **Persistent NVS Flash Calibration:** Tank dimensions (cm), liter capacities, pump flow rates, and thresholds are updated live over MQTT and stored permanently in ESP32 non-volatile flash (`Preferences.h`).
- **Built-In Hydraulic Digital Twin:** Simulates real-time inflow and tap consumption dynamics in liters per minute (`L/min`), with one-click switching to physical ultrasonic and flow sensors.
- **Safety Interlocks:** Hardware E-Stop override (`GPIO 13`), source low-level cutoff, off-state debounced flow-sensor leak detection (`GPIO 33`), and out-of-range sensor fault handling.
- **24/7 Cloud Logger & Report Query Engine:** FastAPI + Paho-MQTT background worker logging telemetry and fault alerts into SQLite (`iwmms_data.db`), with selective filtering and Excel (`.xlsx`) / CSV report exports.

## Live Demo
- **Cloud Control Center & Report Engine:** https://onrender.com

## Repository Files
- `iwmms_server.py` — FastAPI web server, background MQTT telemetry/alert logger, and SQLite query/export API.
- `dashboard.html` — 4-tab responsive operator UI (Live Monitor, Hydraulic Simulator, Flash Calibration, Custom Report Builder).
- `requirements.txt` — Python runtime dependencies (`fastapi`, `uvicorn`, `paho-mqtt`, `pandas`, `openpyxl`).
