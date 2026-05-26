package com.example.charge.function;

import com.example.charge.model.StationMetric;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class StationMetricWindowFunction extends ProcessWindowFunction<StationMetricAccumulator, StationMetric, String, TimeWindow> {
    private static final long serialVersionUID = 1L;

    @Override
    public void process(String stationId, Context context, Iterable<StationMetricAccumulator> elements, Collector<StationMetric> out) {
        StationMetricAccumulator acc = elements.iterator().next();
        StationMetric metric = new StationMetric();
        metric.windowStartMillis = context.window().getStart();
        metric.windowEndMillis = context.window().getEnd();
        metric.stationId = stationId;
        metric.totalEvents = acc.totalEvents;
        metric.uniquePiles = acc.latestStatusByPile.size();

        long charging = 0;
        long idle = 0;
        long fault = 0;
        long offline = 0;
        for (String status : acc.latestStatusByPile.values()) {
            if ("CHARGING".equalsIgnoreCase(status)) {
                charging++;
            } else if ("IDLE".equalsIgnoreCase(status)) {
                idle++;
            } else if ("FAULT".equalsIgnoreCase(status)) {
                fault++;
            } else if ("OFFLINE".equalsIgnoreCase(status)) {
                offline++;
            }
        }

        double latestPowerSum = 0.0;
        for (Double power : acc.latestPowerByPile.values()) {
            latestPowerSum += power == null ? 0.0 : power;
        }

        metric.chargingPiles = charging;
        metric.idlePiles = idle;
        metric.faultPiles = fault;
        metric.offlinePiles = offline;
        metric.avgPowerKw = acc.powerSamples == 0 ? 0.0 : acc.powerSum / acc.powerSamples;
        metric.sumPowerKw = latestPowerSum;
        metric.maxTemperatureC = acc.maxTemperatureC == Double.NEGATIVE_INFINITY ? 0.0 : acc.maxTemperatureC;
        metric.avgTemperatureC = acc.temperatureSamples == 0 ? 0.0 : acc.temperatureSum / acc.temperatureSamples;
        out.collect(metric);
    }
}
