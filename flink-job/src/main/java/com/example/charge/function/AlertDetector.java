package com.example.charge.function;

import com.example.charge.model.PileAlert;
import com.example.charge.model.PileTelemetry;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class AlertDetector extends KeyedProcessFunction<String, PileTelemetry, PileAlert> {
    private static final long serialVersionUID = 1L;

    private final double overTempC;
    private final double maxPowerKw;
    private final double minChargingPowerKw;
    private final long offlineTimeoutMs;

    private transient ValueState<Long> lastSeenTs;
    private transient ValueState<String> lastStationId;
    private transient ValueState<Boolean> offlineAlertOpen;

    public AlertDetector(double overTempC, double maxPowerKw, double minChargingPowerKw, long offlineTimeoutMs) {
        this.overTempC = overTempC;
        this.maxPowerKw = maxPowerKw;
        this.minChargingPowerKw = minChargingPowerKw;
        this.offlineTimeoutMs = offlineTimeoutMs;
    }

    @Override
    public void open(Configuration parameters) {
        lastSeenTs = getRuntimeContext().getState(new ValueStateDescriptor<>("lastSeenTs", Long.class));
        lastStationId = getRuntimeContext().getState(new ValueStateDescriptor<>("lastStationId", String.class));
        offlineAlertOpen = getRuntimeContext().getState(new ValueStateDescriptor<>("offlineAlertOpen", Boolean.class));
    }

    @Override
    public void processElement(PileTelemetry event, Context ctx, Collector<PileAlert> out) throws Exception {
        lastSeenTs.update(event.eventTimeMillis);
        lastStationId.update(event.stationId);
        ctx.timerService().registerEventTimeTimer(event.eventTimeMillis + offlineTimeoutMs);

        if (Boolean.TRUE.equals(offlineAlertOpen.value())) {
            offlineAlertOpen.update(false);
            out.collect(PileAlert.of(
                    alertId("PILE_RECOVERY", event),
                    event.eventTimeMillis,
                    event.stationId,
                    event.pileId,
                    "INFO",
                    "PILE_RECOVERY",
                    "充电桩恢复上报",
                    0,
                    offlineTimeoutMs / 1000.0,
                    event.eventId));
        }

        if (event.temperatureC >= overTempC) {
            out.collect(PileAlert.of(
                    alertId("OVER_TEMPERATURE", event),
                    event.eventTimeMillis,
                    event.stationId,
                    event.pileId,
                    event.temperatureC >= overTempC + 10 ? "CRITICAL" : "MAJOR",
                    "OVER_TEMPERATURE",
                    "充电桩温度过高",
                    event.temperatureC,
                    overTempC,
                    event.eventId));
        }

        if (event.hasFault()) {
            String fault = event.faultCode == null || event.faultCode.isBlank() ? "UNKNOWN" : event.faultCode;
            out.collect(PileAlert.of(
                    alertId("FAULT_CODE", event),
                    event.eventTimeMillis,
                    event.stationId,
                    event.pileId,
                    "MAJOR",
                    "FAULT_CODE",
                    "设备上报故障码: " + fault,
                    1,
                    0,
                    event.eventId));
        }

        if (event.isCharging() && event.powerKw < minChargingPowerKw) {
            out.collect(PileAlert.of(
                    alertId("LOW_POWER_WHILE_CHARGING", event),
                    event.eventTimeMillis,
                    event.stationId,
                    event.pileId,
                    "MINOR",
                    "LOW_POWER_WHILE_CHARGING",
                    "充电中但功率异常偏低",
                    event.powerKw,
                    minChargingPowerKw,
                    event.eventId));
        }

        if (event.powerKw > maxPowerKw) {
            out.collect(PileAlert.of(
                    alertId("POWER_SPIKE", event),
                    event.eventTimeMillis,
                    event.stationId,
                    event.pileId,
                    "CRITICAL",
                    "POWER_SPIKE",
                    "充电功率超过安全阈值",
                    event.powerKw,
                    maxPowerKw,
                    event.eventId));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<PileAlert> out) throws Exception {
        Long lastSeen = lastSeenTs.value();
        if (lastSeen == null) {
            return;
        }

        boolean timerMatchesLatestEvent = timestamp == lastSeen + offlineTimeoutMs;
        boolean alreadyOpen = Boolean.TRUE.equals(offlineAlertOpen.value());
        if (timerMatchesLatestEvent && !alreadyOpen) {
            offlineAlertOpen.update(true);
            String pileId = ctx.getCurrentKey();
            String stationId = lastStationId.value();
            out.collect(PileAlert.of(
                    "PILE_OFFLINE:" + pileId + ":" + lastSeen,
                    timestamp,
                    stationId,
                    pileId,
                    "MAJOR",
                    "PILE_OFFLINE",
                    "充电桩超过阈值未上报数据",
                    offlineTimeoutMs / 1000.0,
                    offlineTimeoutMs / 1000.0,
                    null));
        }
    }

    private String alertId(String type, PileTelemetry event) {
        return type + ":" + event.pileId + ":" + event.eventId;
    }
}
