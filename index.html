"""
HydroWatch backend — FastAPI ingestion + analytics service.

Maps to the "⚙️ Backend Ecosystem" branch of the architecture mindmap:
  Data Ingestion   -> routers/readings.py  (POST /api/readings)
  Analytics Core   -> services/wqi.py      (WQI + threshold engine)
  + stations / alerts / citizen incident reports to support the frontend.

Run locally:
    pip install -r requirements.txt
    uvicorn app.main:app --reload

Docs served at /docs (Swagger) and /redoc.
"""
import asyncio
import random

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.database import init_db, get_connection, SEED_STATIONS
from app.routers import stations, readings, alerts, reports
from app.services.wqi import check_thresholds, worst_status

app = FastAPI(
    title="HydroWatch API",
    description="Real-time water pollution monitoring — ingestion, WQI, alerts, citizen reports.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten to the deployed frontend origin in production
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(stations.router)
app.include_router(readings.router)
app.include_router(alerts.router)
app.include_router(reports.router)


@app.get("/api/health", tags=["meta"])
def health():
    return {"status": "ok"}


@app.on_event("startup")
async def on_startup():
    init_db()
    asyncio.create_task(_simulate_sensor_feed())


# --- Telemetry Pipelines (simulated) ------------------------------------
# Stands in for the LoRaWAN / 4G-5G / MQTT broker path: writes a synthetic
# reading per station every few seconds so the API has live data without
# needing real hardware. Swap this out for an MQTT subscriber that calls
# the same ingestion logic in production.

_last_values = {
    "st-01": {"ph": 7.4, "do_mgl": 8.1, "turbidity_ntu": 1.8, "tds_ppm": 210},
    "st-02": {"ph": 5.9, "do_mgl": 3.4, "turbidity_ntu": 9.7, "tds_ppm": 540},
    "st-03": {"ph": 8.7, "do_mgl": 5.6, "turbidity_ntu": 4.6, "tds_ppm": 320},
    "st-04": {"ph": 7.1, "do_mgl": 7.8, "turbidity_ntu": 2.1, "tds_ppm": 180},
}


def _walk(value, step, lo, hi):
    return max(lo, min(hi, value + random.uniform(-step, step)))


async def _simulate_sensor_feed():
    while True:
        with get_connection() as conn:
            for station_id, vals in _last_values.items():
                vals["ph"] = round(_walk(vals["ph"], 0.15, 5.5, 9.5), 2)
                vals["do_mgl"] = round(_walk(vals["do_mgl"], 0.3, 2, 11), 2)
                vals["turbidity_ntu"] = round(_walk(vals["turbidity_ntu"], 0.5, 0.2, 12), 2)
                vals["tds_ppm"] = round(_walk(vals["tds_ppm"], 12, 90, 620), 1)

                conn.execute(
                    """INSERT INTO readings (station_id, ph, do_mgl, turbidity_ntu, tds_ppm)
                       VALUES (?, ?, ?, ?, ?)""",
                    (station_id, vals["ph"], vals["do_mgl"],
                     vals["turbidity_ntu"], vals["tds_ppm"]),
                )

                violations = check_thresholds(**vals)
                for v in violations:
                    conn.execute(
                        """INSERT INTO alerts (station_id, parameter, value, severity, message)
                           VALUES (?, ?, ?, ?, ?)""",
                        (station_id, v.parameter, v.value, v.severity, v.message),
                    )
            conn.commit()
        await asyncio.sleep(5)
