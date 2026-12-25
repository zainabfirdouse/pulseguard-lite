import contextlib
import random
import sqlite3
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

DB_PATH = "pulseguard.db"


# -----------------------------
# 1. Database Layer (SQLite)
# -----------------------------
@contextlib.contextmanager
def get_db():
    """Open a short-lived SQLite connection with foreign keys and safe transactions."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    """Create normalized relational tables if they do not already exist."""
    with get_db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS devices (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_uid TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL,
                location TEXT NOT NULL,
                max_temp REAL NOT NULL DEFAULT 45.0,
                min_voltage REAL NOT NULL DEFAULT 3.1,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id INTEGER NOT NULL,
                temperature REAL NOT NULL,
                humidity REAL NOT NULL,
                voltage REAL NOT NULL,
                recorded_at TEXT NOT NULL,
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id INTEGER NOT NULL,
                reading_id INTEGER NOT NULL,
                severity TEXT NOT NULL,
                reason TEXT NOT NULL,
                acknowledged INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE,
                FOREIGN KEY (reading_id) REFERENCES readings(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_readings_device_time
                ON readings(device_id, recorded_at);
            CREATE INDEX IF NOT EXISTS idx_alerts_ack
                ON alerts(acknowledged, created_at);
            """
        )


def utc_now_str(offset_minutes=0):
    ts = datetime.now(timezone.utc) + timedelta(minutes=offset_minutes)
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def register_device(device_uid, name, location, max_temp, min_voltage):
    """Register a new sensor node in the devices table."""
    device_uid = device_uid.strip().upper()
    if not device_uid or not name.strip() or not location.strip():
        return False, "Device ID, name, and location are required."

    try:
        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO devices (device_uid, name, location, max_temp, min_voltage, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (device_uid, name.strip(), location.strip(), float(max_temp), float(min_voltage), utc_now_str()),
            )
        return True, f"Device {device_uid} registered."
    except sqlite3.IntegrityError:
        return False, f"Device ID '{device_uid}' already exists."


# -----------------------------
# 2. Validation & Anomaly Engine
# -----------------------------
def validate_reading(temperature, humidity, voltage):
    """Reject physically invalid telemetry payloads before writing to SQL."""
    if not (-40.0 <= temperature <= 150.0):
        return False, "Temperature must be between -40 C and 150 C."
    if not (0.0 <= humidity <= 100.0):
        return False, "Humidity must be between 0% and 100%."
    if not (0.0 <= voltage <= 24.0):
        return False, "Voltage must be between 0 V and 24 V."
    return True, ""


def ingest_reading(device_uid, temperature, humidity, voltage, recorded_at=None):
    """Store a telemetry reading and run rule-based + rolling-baseline anomaly checks."""
    temperature = round(float(temperature), 2)
    humidity = round(float(humidity), 2)
    voltage = round(float(voltage), 2)

    valid, err = validate_reading(temperature, humidity, voltage)
    if not valid:
        return False, err, []

    timestamp = recorded_at or utc_now_str()

    with get_db() as conn:
        device = conn.execute(
            "SELECT * FROM devices WHERE device_uid = ?",
            (device_uid.strip().upper(),),
        ).fetchone()
        if not device:
            return False, f"Unknown device '{device_uid}'.", []

        # Fetch last 5 temperatures BEFORE inserting the current reading
        prev_rows = conn.execute(
            """
            SELECT temperature FROM readings
            WHERE device_id = ?
            ORDER BY id DESC LIMIT 5
            """,
            (device["id"],),
        ).fetchall()
        prev_temps = [row["temperature"] for row in prev_rows]

        cur = conn.execute(
            """
            INSERT INTO readings (device_id, temperature, humidity, voltage, recorded_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (device["id"], temperature, humidity, voltage, timestamp),
        )
        reading_id = cur.lastrowid

        triggered_alerts = []

        # Rule 1: Static critical thresholds
        if temperature > device["max_temp"]:
            triggered_alerts.append(
                ("CRITICAL", f"Overheat detected: {temperature} C exceeded limit ({device['max_temp']} C)")
            )
        if voltage < device["min_voltage"]:
            triggered_alerts.append(
                ("CRITICAL", f"Voltage drop: {voltage} V fell below minimum ({device['min_voltage']} V)")
            )

        # Rule 2: Rolling-average thermal spike warning
        if len(prev_temps) >= 5:
            rolling_avg = sum(prev_temps) / len(prev_temps)
            if abs(temperature - rolling_avg) >= 8.0 and temperature <= device["max_temp"]:
                triggered_alerts.append(
                    ("WARNING", f"Sudden thermal spike: {temperature} C vs rolling avg {rolling_avg:.1f} C")
                )

        for severity, reason in triggered_alerts:
            conn.execute(
                """
                INSERT INTO alerts (device_id, reading_id, severity, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (device["id"], reading_id, severity, reason, timestamp),
            )

    return True, "Reading recorded.", triggered_alerts


def seed_initial_data():
    """Populate realistic sample ESP32 nodes on first launch so the live app is demo-ready."""
    with get_db() as conn:
        count = conn.execute("SELECT COUNT(*) AS c FROM devices").fetchone()["c"]
        if count > 0:
            return

    sample_devices = [
        ("ESP32-LAB-01", "ECE Embedded Lab Node", "Block B - Lab 2", 42.0, 3.1),
        ("ESP32-SRV-02", "Server Rack Thermal Sensor", "Data Center Rack 4", 38.0, 3.2),
        ("ESP32-PWR-03", "Battery Enclosure Monitor", "UPS Room", 45.0, 3.0),
    ]
    for uid, name, loc, max_t, min_v in sample_devices:
        register_device(uid, name, loc, max_t, min_v)

    base_temps = {"ESP32-LAB-01": 28.0, "ESP32-SRV-02": 31.0, "ESP32-PWR-03": 30.0}
    for uid, base_t in base_temps.items():
        for i in range(6):
            offset = -(6 - i) * 10
            ingest_reading(
                uid,
                base_t + random.uniform(-1.2, 1.2),
                random.uniform(45.0, 58.0),
                random.uniform(3.26, 3.34),
                recorded_at=utc_now_str(offset),
            )

    # Seed one active alert so reviewers immediately see anomaly tracking in action
    ingest_reading("ESP32-SRV-02", 41.6, 52.0, 3.29, recorded_at=utc_now_str(-2))


# -----------------------------
# 3. Query Helpers
# -----------------------------
def load_devices():
    with get_db() as conn:
        return pd.read_sql_query("SELECT * FROM devices ORDER BY device_uid", conn)


def load_readings(device_uid=None, limit=100):
    query = """
        SELECT r.id, d.device_uid, d.location, r.temperature, r.humidity, r.voltage, r.recorded_at
        FROM readings r
        JOIN devices d ON r.device_id = d.id
    """
    params = []
    if device_uid and device_uid != "All Devices":
        query += " WHERE d.device_uid = ?"
        params.append(device_uid)
    query += " ORDER BY r.id DESC LIMIT ?"
    params.append(limit)
    with get_db() as conn:
        return pd.read_sql_query(query, conn, params=params)


def load_alerts(status_filter="Open"):
    query = """
        SELECT a.id, d.device_uid, d.location, a.severity, a.reason,
               CASE WHEN a.acknowledged = 1 THEN 'Acknowledged' ELSE 'Open' END AS status,
               a.created_at
        FROM alerts a
        JOIN devices d ON a.device_id = d.id
    """
    if status_filter == "Open":
        query += " WHERE a.acknowledged = 0"
    elif status_filter == "Acknowledged":
        query += " WHERE a.acknowledged = 1"
    query += " ORDER BY a.id DESC"
    with get_db() as conn:
        return pd.read_sql_query(query, conn)


def acknowledge_alert(alert_id):
    with get_db() as conn:
        conn.execute("UPDATE alerts SET acknowledged = 1 WHERE id = ?", (int(alert_id),))


# -----------------------------
# 4. Streamlit Dashboard UI
# -----------------------------
st.set_page_config(page_title="PulseGuard Lite | IoT Telemetry Monitor", layout="wide")
init_db()
seed_initial_data()

st.title("PulseGuard Lite — IoT Telemetry & Anomaly Monitor")
st.caption("Python + Streamlit + SQLite relational monitoring system with rule-based & rolling-baseline anomaly detection.")

devices_df = load_devices()
all_readings_df = load_readings(limit=500)
open_alerts_df = load_alerts("Open")

# Top KPI Cards
col1, col2, col3, col4 = st.columns(4)
col1.metric("Registered Devices", len(devices_df))
col2.metric("Stored Readings", len(all_readings_df))
col3.metric("Open Alerts", len(open_alerts_df))
col4.metric("Fleet Status", "Healthy" if len(open_alerts_df) == 0 else "Attention Needed")

# Sidebar Controls (Live Simulator + Device Registration)
st.sidebar.header("Device Controls & Simulator")
device_uids = devices_df["device_uid"].tolist()
selected_uid = st.sidebar.selectbox("Select ESP32 Node", device_uids)

if st.sidebar.button("Simulate Normal Reading", use_container_width=True):
    temp = random.uniform(26.0, 33.0)
    hum = random.uniform(44.0, 60.0)
    volt = random.uniform(3.25, 3.35)
    ok, msg, alerts = ingest_reading(selected_uid, temp, hum, volt)
    st.sidebar.success(f"Sent normal reading ({temp:.1f} C, {volt:.2f} V) to {selected_uid}.")
    st.rerun()

if st.sidebar.button("Simulate Fault Spike", type="primary", use_container_width=True):
    temp = random.uniform(49.0, 58.0)
    hum = random.uniform(35.0, 50.0)
    volt = random.uniform(2.75, 2.95)
    ok, msg, alerts = ingest_reading(selected_uid, temp, hum, volt)
    st.sidebar.warning(f"Spike sent ({temp:.1f} C, {volt:.2f} V) — {len(alerts)} alert(s) logged.")
    st.rerun()

st.sidebar.divider()
with st.sidebar.expander("Register New Device"):
    with st.form("register_device_form", clear_on_submit=True):
        new_uid = st.text_input("Device UID", placeholder="ESP32-LAB-04")
        new_name = st.text_input("Device Name", placeholder="Thermal Chamber Node")
        new_loc = st.text_input("Location", placeholder="ECE Block - Room 105")
        new_max_t = st.number_input("Max Temp Threshold (C)", value=45.0, step=1.0)
        new_min_v = st.number_input("Min Voltage Threshold (V)", value=3.1, step=0.1)
        if st.form_submit_button("Add Device"):
            ok, msg = register_device(new_uid, new_name, new_loc, new_max_t, new_min_v)
            if ok:
                st.success(msg)
                st.rerun()
            else:
                st.error(msg)

# Main Workspace Tabs
tab1, tab2, tab3 = st.tabs(["Live Telemetry", "Alert Center", "Manual & CSV Ingestion"])

with tab1:
    filter_choice = st.selectbox("Filter Telemetry View", ["All Devices"] + device_uids)
    filtered_readings = load_readings(device_uid=filter_choice, limit=100)

    if not filtered_readings.empty:
        chart_source = filtered_readings.sort_values("id")
        c1, c2 = st.columns(2)
        with c1:
            st.subheader("Temperature Trend (C)")
            st.line_chart(chart_source.set_index("recorded_at")[["temperature"]])
        with c2:
            st.subheader("Supply Voltage Trend (V)")
            st.line_chart(chart_source.set_index("recorded_at")[["voltage"]])

        st.subheader("Recent Sensor Readings")
        st.dataframe(filtered_readings, use_container_width=True, hide_index=True)

        csv_bytes = filtered_readings.to_csv(index=False).encode("utf-8")
        st.download_button(
            "Export Filtered Telemetry as CSV",
            data=csv_bytes,
            file_name="pulseguard_telemetry.csv",
            mime="text/csv",
        )
    else:
        st.info("No readings recorded for this device yet.")

with tab2:
    status_filter = st.radio("Filter Alerts", ["Open", "Acknowledged", "All"], horizontal=True)
    alerts_df = load_alerts(status_filter)

    if not alerts_df.empty:
        st.dataframe(alerts_df, use_container_width=True, hide_index=True)
    else:
        st.success(f"No {status_filter.lower()} alerts found.")

    if not open_alerts_df.empty:
        st.subheader("Acknowledge an Open Alert")
        ack_col1, ack_col2 = st.columns([3, 1])
        alert_options = {
            f"Alert #{row['id']} | {row['device_uid']} ({row['severity']}): {row['reason']}": row["id"]
            for _, row in open_alerts_df.iterrows()
        }
        chosen_label = ack_col1.selectbox("Select alert to resolve", list(alert_options.keys()))
        if ack_col2.button("Acknowledge", use_container_width=True):
            acknowledge_alert(alert_options[chosen_label])
            st.success("Alert marked as acknowledged.")
            st.rerun()

with tab3:
    col_manual, col_csv = st.columns(2)

    with col_manual:
        st.subheader("Submit Manual Reading")
        with st.form("manual_reading_form"):
            m_uid = st.selectbox("Device", device_uids, key="manual_uid")
            m_temp = st.number_input("Temperature (C)", value=32.0, step=0.5)
            m_hum = st.number_input("Humidity (%)", value=55.0, step=1.0)
            m_volt = st.number_input("Voltage (V)", value=3.30, step=0.05)
            if st.form_submit_button("Ingest Reading"):
                ok, msg, alerts = ingest_reading(m_uid, m_temp, m_hum, m_volt)
                if ok:
                    if alerts:
                        st.warning(f"{msg} Triggered {len(alerts)} alert(s).")
                    else:
                        st.success(f"{msg} Status: Normal.")
                    st.rerun()
                else:
                    st.error(msg)

    with col_csv:
        st.subheader("Bulk CSV Upload")
        st.write("Required columns: `device_uid, temperature, humidity, voltage`")

        sample_csv = (
            "device_uid,temperature,humidity,voltage\n"
            "ESP32-LAB-01,29.4,51.0,3.30\n"
            "ESP32-LAB-01,47.8,48.5,3.28\n"
            "ESP32-PWR-03,31.2,54.0,2.85\n"
        )
        st.download_button(
            "Download Sample CSV",
            data=sample_csv.encode("utf-8"),
            file_name="sample_telemetry.csv",
            mime="text/csv",
        )

        uploaded_file = st.file_uploader("Upload Telemetry CSV", type=["csv"])
        if uploaded_file is not None and st.button("Process Uploaded CSV"):
            try:
                upload_df = pd.read_csv(uploaded_file)
                upload_df.columns = [c.strip().lower() for c in upload_df.columns]
                required = {"device_uid", "temperature", "humidity", "voltage"}
                if not required.issubset(set(upload_df.columns)):
                    st.error(f"CSV must contain columns: {', '.join(sorted(required))}")
                else:
                    imported, alert_count, skipped = 0, 0, 0
                    for _, row in upload_df.iterrows():
                        try:
                            ok, _, alerts = ingest_reading(
                                str(row["device_uid"]),
                                float(row["temperature"]),
                                float(row["humidity"]),
                                float(row["voltage"]),
                            )
                            if ok:
                                imported += 1
                                alert_count += len(alerts)
                            else:
                                skipped += 1
                        except (ValueError, TypeError):
                            skipped += 1
                    st.success(
                        f"Processed CSV: {imported} imported, {alert_count} alert(s) triggered, {skipped} row(s) skipped."
                    )
                    st.rerun()
            except Exception as exc:
                st.error(f"Failed to read CSV: {exc}")