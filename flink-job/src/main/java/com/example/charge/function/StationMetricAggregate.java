package com.example.charge.function;

import com.example.charge.model.PileTelemetry;
import org.apache.flink.api.common.functions.AggregateFunction;

public class StationMetricAggregate implements AggregateFunction<PileTelemetry, StationMetricAccumulator, StationMetricAccumulator> {
    private static final long serialVersionUID = 1L;

    @Override
    public StationMetricAccumulator createAccumulator() {
        return new StationMetricAccumulator();
    }

    @Override
    public StationMetricAccumulator add(PileTelemetry event, StationMetricAccumulator acc) {
        acc.totalEvents += 1;
        acc.powerSum += safe(event.powerKw);
        acc.powerSamples += 1;
        acc.temperatureSum += safe(event.temperatureC);
        acc.temperatureSamples += 1;
        acc.maxTemperatureC = Math.max(acc.maxTemperatureC, safe(event.temperatureC));

        Long previousTs = acc.latestTsByPile.get(event.pileId);
        if (previousTs == null || event.eventTimeMillis >= previousTs) {
            acc.latestTsByPile.put(event.pileId, event.eventTimeMillis);
            acc.latestStatusByPile.put(event.pileId, event.status == null ? "UNKNOWN" : event.status);
            acc.latestPowerByPile.put(event.pileId, safe(event.powerKw));
        }
        return acc;
    }

    @Override
    public StationMetricAccumulator getResult(StationMetricAccumulator acc) {
        return acc;
    }

    @Override
    public StationMetricAccumulator merge(StationMetricAccumulator a, StationMetricAccumulator b) {
        a.totalEvents += b.totalEvents;
        a.powerSum += b.powerSum;
        a.powerSamples += b.powerSamples;
        a.temperatureSum += b.temperatureSum;
        a.temperatureSamples += b.temperatureSamples;
        a.maxTemperatureC = Math.max(a.maxTemperatureC, b.maxTemperatureC);

        for (String pileId : b.latestTsByPile.keySet()) {
            Long ts = b.latestTsByPile.get(pileId);
            Long previousTs = a.latestTsByPile.get(pileId);
            if (previousTs == null || ts >= previousTs) {
                a.latestTsByPile.put(pileId, ts);
                a.latestStatusByPile.put(pileId, b.latestStatusByPile.get(pileId));
                a.latestPowerByPile.put(pileId, b.latestPowerByPile.get(pileId));
            }
        }
        return a;
    }

    private double safe(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return 0.0;
        }
        return value;
    }
}
