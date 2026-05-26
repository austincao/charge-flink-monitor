CREATE TABLE IF NOT EXISTS pile_latest (
  pile_id TEXT PRIMARY KEY,
  station_id TEXT NOT NULL,
  station_name TEXT,
  city TEXT,
  connector_id INTEGER,
  event_ts TIMESTAMPTZ NOT NULL,
  ingest_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  status TEXT NOT NULL,
  voltage DOUBLE PRECISION,
  current_amp DOUBLE PRECISION,
  power_kw DOUBLE PRECISION,
  temperature_c DOUBLE PRECISION,
  soc DOUBLE PRECISION,
  meter_kwh DOUBLE PRECISION,
  session_id TEXT,
  user_id TEXT,
  fault_code TEXT,
  lat DOUBLE PRECISION,
  lon DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS station_minute_metrics (
  window_start TIMESTAMPTZ NOT NULL,
  window_end TIMESTAMPTZ NOT NULL,
  station_id TEXT NOT NULL,
  total_events BIGINT NOT NULL,
  unique_piles BIGINT NOT NULL,
  charging_piles BIGINT NOT NULL,
  idle_piles BIGINT NOT NULL,
  fault_piles BIGINT NOT NULL,
  offline_piles BIGINT NOT NULL,
  avg_power_kw DOUBLE PRECISION,
  sum_power_kw DOUBLE PRECISION,
  max_temperature_c DOUBLE PRECISION,
  avg_temperature_c DOUBLE PRECISION,
  PRIMARY KEY (window_start, station_id)
);

CREATE TABLE IF NOT EXISTS alerts (
  alert_id TEXT PRIMARY KEY,
  alert_ts TIMESTAMPTZ NOT NULL,
  station_id TEXT,
  pile_id TEXT NOT NULL,
  severity TEXT NOT NULL,
  alert_type TEXT NOT NULL,
  message TEXT NOT NULL,
  value DOUBLE PRECISION,
  threshold DOUBLE PRECISION,
  source_event_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pile_latest_station ON pile_latest(station_id);
CREATE INDEX IF NOT EXISTS idx_pile_latest_event_ts ON pile_latest(event_ts DESC);
CREATE INDEX IF NOT EXISTS idx_station_metrics_station_time ON station_minute_metrics(station_id, window_start DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts(alert_ts DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_station_time ON alerts(station_id, alert_ts DESC);
