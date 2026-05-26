package com.example.charge;

import com.example.charge.function.AlertDetector;
import com.example.charge.function.StationMetricAggregate;
import com.example.charge.function.StationMetricWindowFunction;
import com.example.charge.model.PileAlert;
import com.example.charge.model.PileTelemetry;
import com.example.charge.model.StationMetric;
import com.example.charge.serde.PileTelemetryDeserializationSchema;
import com.example.charge.sink.PostgresSinks;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

public class ChargingPileMonitoringJob {

    public static void main(String[] args) throws Exception {
        String kafkaBootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092");
        String topic = env("INPUT_TOPIC", "pile-telemetry");
        String jdbcUrl = env("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/charge_monitor");
        String jdbcUser = env("POSTGRES_USER", "flink");
        String jdbcPassword = env("POSTGRES_PASSWORD", "flink");

        int parallelism = Integer.parseInt(env("FLINK_PARALLELISM", "2"));
        double overTempC = Double.parseDouble(env("OVER_TEMP_C", "72"));
        double maxPowerKw = Double.parseDouble(env("MAX_POWER_KW", "160"));
        double minChargingPowerKw = Double.parseDouble(env("MIN_CHARGING_POWER_KW", "2"));
        long offlineTimeoutMs = Long.parseLong(env("OFFLINE_TIMEOUT_MS", "45000"));
        long checkpointIntervalMs = Long.parseLong(env("CHECKPOINT_INTERVAL_MS", "10000"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(checkpointIntervalMs);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);
        env.getCheckpointConfig().setCheckpointTimeout(60000);

        KafkaSource<PileTelemetry> source = KafkaSource.<PileTelemetry>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(topic)
                .setGroupId("charge-monitoring-flink")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new PileTelemetryDeserializationSchema())
                .build();

        WatermarkStrategy<PileTelemetry> watermarkStrategy = WatermarkStrategy
                .<PileTelemetry>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                .withTimestampAssigner((event, recordTimestamp) -> event.eventTimeMillis)
                .withIdleness(Duration.ofSeconds(30));

        DataStream<PileTelemetry> events = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka pile telemetry source")
                .assignTimestampsAndWatermarks(watermarkStrategy)
                .name("Event time + watermark");

        events.addSink(PostgresSinks.pileLatestSink(jdbcUrl, jdbcUser, jdbcPassword))
                .name("PostgreSQL pile_latest upsert");

        DataStream<PileAlert> alerts = events
                .keyBy(event -> event.pileId)
                .process(new AlertDetector(overTempC, maxPowerKw, minChargingPowerKw, offlineTimeoutMs))
                .name("Keyed alert detector");

        alerts.addSink(PostgresSinks.alertSink(jdbcUrl, jdbcUser, jdbcPassword))
                .name("PostgreSQL alerts insert");

        DataStream<StationMetric> stationMetrics = events
                .keyBy(event -> event.stationId)
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .aggregate(new StationMetricAggregate(), new StationMetricWindowFunction())
                .name("Station 1-minute event-time windows");

        stationMetrics.addSink(PostgresSinks.stationMetricSink(jdbcUrl, jdbcUser, jdbcPassword))
                .name("PostgreSQL station_minute_metrics upsert");

        env.execute("Charge Pile Realtime Monitoring");
    }

    private static String env(String key, String defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return value;
    }
}
