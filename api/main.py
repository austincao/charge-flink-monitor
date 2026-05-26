import os
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "charge_monitor"),
    "user": os.getenv("POSTGRES_USER", "flink"),
    "password": os.getenv("POSTGRES_PASSWORD", "flink"),
}

app = FastAPI(title="Charge Flink Monitor API", version="1.0.0")

origins = [o.strip() for o in os.getenv("API_CORS_ORIGINS", "*").split(",") if o.strip()]
allow_credentials = "*" not in origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=allow_credentials,
    allow_methods=["*"],
    allow_headers=["*"],
)


@contextmanager
def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        yield conn
    finally:
        conn.close()


def query_all(sql: str, params: Optional[tuple] = None) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params or ())
            return [dict(row) for row in cur.fetchall()]


def query_one(sql: str, params: Optional[tuple] = None) -> Dict[str, Any]:
    rows = query_all(sql, params)
    return rows[0] if rows else {}


@app.get("/api/health")
def health():
    try:
        query_one("select 1 as ok")
        return {"status": "ok"}
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@app.get("/api/kpis")
def kpis():
    latest = query_one(
        """
        SELECT
          count(*)::int AS total_piles,
          count(*) FILTER (WHERE event_ts > now() - interval '60 seconds')::int AS reporting_piles,
          count(*) FILTER (WHERE status = 'CHARGING')::int AS charging_piles,
          count(*) FILTER (WHERE status = 'IDLE')::int AS idle_piles,
          count(*) FILTER (WHERE status = 'FAULT')::int AS fault_piles,
          count(*) FILTER (WHERE event_ts <= now() - interval '60 seconds')::int AS stale_piles,
          coalesce(sum(power_kw), 0)::float AS total_power_kw,
          coalesce(avg(temperature_c), 0)::float AS avg_temperature_c,
          coalesce(max(temperature_c), 0)::float AS max_temperature_c
        FROM pile_latest
        """
    )
    alerts = query_one(
        """
        SELECT
          count(*) FILTER (WHERE alert_ts > now() - interval '10 minutes')::int AS alerts_10m,
          count(*) FILTER (WHERE severity = 'CRITICAL' AND alert_ts > now() - interval '10 minutes')::int AS critical_10m,
          count(*) FILTER (WHERE severity = 'MAJOR' AND alert_ts > now() - interval '10 minutes')::int AS major_10m
        FROM alerts
        """
    )
    return {**latest, **alerts}


@app.get("/api/stations")
def stations():
    return query_all(
        """
        WITH latest_metric AS (
          SELECT DISTINCT ON (station_id)
            station_id, window_start, window_end, total_events, unique_piles,
            charging_piles, idle_piles, fault_piles, offline_piles,
            avg_power_kw, sum_power_kw, max_temperature_c, avg_temperature_c
          FROM station_minute_metrics
          ORDER BY station_id, window_start DESC
        ), latest_dim AS (
          SELECT
            station_id,
            max(station_name) AS station_name,
            max(city) AS city,
            avg(lat)::float AS lat,
            avg(lon)::float AS lon,
            count(*)::int AS pile_count
          FROM pile_latest
          GROUP BY station_id
        )
        SELECT
          d.station_id,
          d.station_name,
          d.city,
          d.lat,
          d.lon,
          d.pile_count,
          m.window_start,
          m.window_end,
          coalesce(m.total_events, 0) AS total_events,
          coalesce(m.unique_piles, 0) AS unique_piles,
          coalesce(m.charging_piles, 0) AS charging_piles,
          coalesce(m.idle_piles, 0) AS idle_piles,
          coalesce(m.fault_piles, 0) AS fault_piles,
          coalesce(m.offline_piles, 0) AS offline_piles,
          coalesce(m.avg_power_kw, 0)::float AS avg_power_kw,
          coalesce(m.sum_power_kw, 0)::float AS sum_power_kw,
          coalesce(m.max_temperature_c, 0)::float AS max_temperature_c,
          coalesce(m.avg_temperature_c, 0)::float AS avg_temperature_c
        FROM latest_dim d
        LEFT JOIN latest_metric m ON d.station_id = m.station_id
        ORDER BY d.station_id
        """
    )


@app.get("/api/piles")
def piles(station_id: Optional[str] = None, limit: int = Query(200, ge=1, le=500)):
    if station_id:
        return query_all(
            """
            SELECT pile_id, station_id, station_name, city, connector_id, event_ts, status,
                   voltage, current_amp, power_kw, temperature_c, soc, meter_kwh,
                   session_id, user_id, fault_code, lat, lon,
                   extract(epoch from (now() - event_ts))::int AS seconds_since_seen
            FROM pile_latest
            WHERE station_id = %s
            ORDER BY pile_id
            LIMIT %s
            """,
            (station_id, limit),
        )
    return query_all(
        """
        SELECT pile_id, station_id, station_name, city, connector_id, event_ts, status,
               voltage, current_amp, power_kw, temperature_c, soc, meter_kwh,
               session_id, user_id, fault_code, lat, lon,
               extract(epoch from (now() - event_ts))::int AS seconds_since_seen
        FROM pile_latest
        ORDER BY station_id, pile_id
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/api/alerts")
def alerts(limit: int = Query(50, ge=1, le=200)):
    return query_all(
        """
        SELECT alert_id, alert_ts, station_id, pile_id, severity, alert_type,
               message, value, threshold, source_event_id, created_at
        FROM alerts
        ORDER BY alert_ts DESC
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/api/power-trend")
def power_trend(station_id: Optional[str] = None, minutes: int = Query(30, ge=5, le=240)):
    if station_id:
        return query_all(
            """
            SELECT window_start, station_id, round(sum_power_kw::numeric, 2)::float AS sum_power_kw,
                   round(avg_power_kw::numeric, 2)::float AS avg_power_kw,
                   round(max_temperature_c::numeric, 2)::float AS max_temperature_c
            FROM station_minute_metrics
            WHERE window_start > now() - (%s || ' minutes')::interval
              AND station_id = %s
            ORDER BY window_start ASC
            """,
            (minutes, station_id),
        )
    return query_all(
        """
        SELECT window_start, 'ALL' AS station_id,
               round(sum(sum_power_kw)::numeric, 2)::float AS sum_power_kw,
               round(avg(avg_power_kw)::numeric, 2)::float AS avg_power_kw,
               round(max(max_temperature_c)::numeric, 2)::float AS max_temperature_c
        FROM station_minute_metrics
        WHERE window_start > now() - (%s || ' minutes')::interval
        GROUP BY window_start
        ORDER BY window_start ASC
        """,
        (minutes,),
    )


@app.get("/api/station-layout")
def station_layout():
    return query_all(
        """
        SELECT
          station_id,
          max(station_name) AS station_name,
          max(city) AS city,
          avg(lat)::float AS lat,
          avg(lon)::float AS lon,
          count(*)::int AS pile_count,
          count(*) FILTER (WHERE status = 'CHARGING')::int AS charging_piles,
          count(*) FILTER (WHERE status = 'FAULT')::int AS fault_piles,
          sum(power_kw)::float AS total_power_kw
        FROM pile_latest
        GROUP BY station_id
        ORDER BY station_id
        """
    )
