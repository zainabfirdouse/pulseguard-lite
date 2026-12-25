# PulseGuard Lite — IoT Telemetry & Anomaly Monitoring System

A lightweight full-stack monitoring application built with **Python, Streamlit, and SQLite** to ingest sensor telemetry (designed around ESP32 hardware nodes), validate incoming readings, detect threshold/rolling-baseline anomalies, and track incident acknowledgements.

## Key Features
- **Normalized Relational Schema:** Three linked SQLite tables (`devices`, `readings`, `alerts`) with foreign key constraints and indexes.
- **Validation & Anomaly Detection:** Rejects physically invalid readings, flags static threshold breaches (`CRITICAL`), and detects sudden thermal deviations against a 5-reading rolling baseline (`WARNING`).
- **Multiple Ingestion Modes:** Built-in virtual ESP32 simulator, manual entry form, and validated bulk CSV upload.
- **Operations Dashboard:** Live KPI metrics, temperature/voltage trend charts, alert acknowledgement workflow, and filtered CSV export.

## Run Locally
```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
streamlit run app.py