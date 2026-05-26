package com.example.charge.sink;

import com.example.charge.model.PileAlert;
import com.example.charge.model.PileTelemetry;
import com.example.charge.model.StationMetric;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

public final class PostgresSinks {
    private PostgresSinks() {
    }

    public static SinkFunction<PileTelemetry> pileLatestSink(String jdbcUrl, String username, String password) {
        String sql = """
                INSERT INTO pile_latest (
                  pile_id, station_id, station_name, city, connector_id, event_ts, status,
                  voltage, current_amp, power_kw, temperature_c, soc, meter_kwh,
                  session_id, user_id, fault_code, lat, lon
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (pile_id) DO UPDATE SET
                  station_id = EXCLUDED.station_id,
                  station_name = EXCLUDED.station_name,
                  city = EXCLUDED.city,
                  connector_id = EXCLUDED.connector_id,
                  event_ts = EXCLUDED.event_ts,
                  ingest_ts = now(),
                  status = EXCLUDED.status,
                  voltage = EXCLUDED.voltage,
                  current_amp = EXCLUDED.current_amp,
                  power_kw = EXCLUDED.power_kw,
                  temperature_c = EXCLUDED.temperature_c,
                  soc = EXCLUDED.soc,
                  meter_kwh = EXCLUDED.meter_kwh,
                  session_id = EXCLUDED.session_id,
                  user_id = EXCLUDED.user_id,
                  fault_code = EXCLUDED.fault_code,
                  lat = EXCLUDED.lat,
                  lon = EXCLUDED.lon
                WHERE pile_latest.event_ts <= EXCLUDED.event_ts
                """;

        return JdbcSink.sink(sql, (ps, event) -> {
            ps.setString(1, event.pileId);
            ps.setString(2, event.stationId);
            ps.setString(3, event.stationName);
            ps.setString(4, event.city);
            ps.setInt(5, event.connectorId);
            ps.setObject(6, toTimestamp(event.eventTimeMillis));
            ps.setString(7, event.status);
            ps.setDouble(8, safe(event.voltage));
            ps.setDouble(9, safe(event.currentAmp));
            ps.setDouble(10, safe(event.powerKw));
            ps.setDouble(11, safe(event.temperatureC));
            ps.setDouble(12, safe(event.soc));
            ps.setDouble(13, safe(event.meterKwh));
            ps.setString(14, event.sessionId);
            ps.setString(15, event.userId);
            ps.setString(16, event.faultCode);
            ps.setDouble(17, safe(event.lat));
            ps.setDouble(18, safe(event.lon));
        }, executionOptions(), connectionOptions(jdbcUrl, username, password));
    }

    public static SinkFunction<StationMetric> stationMetricSink(String jdbcUrl, String username, String password) {
        String sql = """
                INSERT INTO station_minute_metrics (
                  window_start, window_end, station_id, total_events, unique_piles,
                  charging_piles, idle_piles, fault_piles, offline_piles,
                  avg_power_kw, sum_power_kw, max_temperature_c, avg_temperature_c
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (window_start, station_id) DO UPDATE SET
                  window_end = EXCLUDED.window_end,
                  total_events = EXCLUDED.total_events,
                  unique_piles = EXCLUDED.unique_piles,
                  charging_piles = EXCLUDED.charging_piles,
                  idle_piles = EXCLUDED.idle_piles,
                  fault_piles = EXCLUDED.fault_piles,
                  offline_piles = EXCLUDED.offline_piles,
                  avg_power_kw = EXCLUDED.avg_power_kw,
                  sum_power_kw = EXCLUDED.sum_power_kw,
                  max_temperature_c = EXCLUDED.max_temperature_c,
                  avg_temperature_c = EXCLUDED.avg_temperature_c
                """;

        return JdbcSink.sink(sql, (ps, metric) -> {
            ps.setObject(1, toTimestamp(metric.windowStartMillis));
            ps.setObject(2, toTimestamp(metric.windowEndMillis));
            ps.setString(3, metric.stationId);
            ps.setLong(4, metric.totalEvents);
            ps.setLong(5, metric.uniquePiles);
            ps.setLong(6, metric.chargingPiles);
            ps.setLong(7, metric.idlePiles);
            ps.setLong(8, metric.faultPiles);
            ps.setLong(9, metric.offlinePiles);
            ps.setDouble(10, safe(metric.avgPowerKw));
            ps.setDouble(11, safe(metric.sumPowerKw));
            ps.setDouble(12, safe(metric.maxTemperatureC));
            ps.setDouble(13, safe(metric.avgTemperatureC));
        }, executionOptions(), connectionOptions(jdbcUrl, username, password));
    }

    public static SinkFunction<PileAlert> alertSink(String jdbcUrl, String username, String password) {
        String sql = """
                INSERT INTO alerts (
                  alert_id, alert_ts, station_id, pile_id, severity, alert_type,
                  message, value, threshold, source_event_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (alert_id) DO NOTHING
                """;

        return JdbcSink.sink(sql, (ps, alert) -> {
            ps.setString(1, alert.alertId);
            ps.setObject(2, toTimestamp(alert.alertTimeMillis));
            ps.setString(3, alert.stationId);
            ps.setString(4, alert.pileId);
            ps.setString(5, alert.severity);
            ps.setString(6, alert.alertType);
            ps.setString(7, alert.message);
            ps.setDouble(8, safe(alert.value));
            ps.setDouble(9, safe(alert.threshold));
            ps.setString(10, alert.sourceEventId);
        }, executionOptions(), connectionOptions(jdbcUrl, username, password));
    }

    private static JdbcExecutionOptions executionOptions() {
        return JdbcExecutionOptions.builder()
                .withBatchSize(50)
                .withBatchIntervalMs(1000)
                .withMaxRetries(3)
                .build();
    }

    private static JdbcConnectionOptions connectionOptions(String jdbcUrl, String username, String password) {
        return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(jdbcUrl)
                .withDriverName("org.postgresql.Driver")
                .withUsername(username)
                .withPassword(password)
                .build();
    }

    private static OffsetDateTime toTimestamp(long millis) {
        return Instant.ofEpochMilli(millis).atOffset(ZoneOffset.UTC);
    }

    private static double safe(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return 0.0;
        }
        return value;
    }
}
