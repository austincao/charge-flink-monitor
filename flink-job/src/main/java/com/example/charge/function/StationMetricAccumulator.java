package com.example.charge.function;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class StationMetricAccumulator implements Serializable {
    private static final long serialVersionUID = 1L;

    public long totalEvents;
    public double powerSum;
    public long powerSamples;
    public double temperatureSum;
    public long temperatureSamples;
    public double maxTemperatureC = Double.NEGATIVE_INFINITY;

    public Map<String, Long> latestTsByPile = new HashMap<>();
    public Map<String, String> latestStatusByPile = new HashMap<>();
    public Map<String, Double> latestPowerByPile = new HashMap<>();
}
