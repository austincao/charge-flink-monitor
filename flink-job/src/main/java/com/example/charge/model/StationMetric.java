package com.example.charge.model;

import java.io.Serializable;

public class StationMetric implements Serializable {
    private static final long serialVersionUID = 1L;

    public long windowStartMillis;
    public long windowEndMillis;
    public String stationId;
    public long totalEvents;
    public long uniquePiles;
    public long chargingPiles;
    public long idlePiles;
    public long faultPiles;
    public long offlinePiles;
    public double avgPowerKw;
    public double sumPowerKw;
    public double maxTemperatureC;
    public double avgTemperatureC;

    public StationMetric() {
    }
}
