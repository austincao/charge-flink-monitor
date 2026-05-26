package com.example.charge.model;

import java.io.Serializable;

public class PileTelemetry implements Serializable {
    private static final long serialVersionUID = 1L;

    public String eventId;
    public long eventTimeMillis;
    public String stationId;
    public String stationName;
    public String city;
    public String pileId;
    public int connectorId;
    public String status;
    public double voltage;
    public double currentAmp;
    public double powerKw;
    public double temperatureC;
    public double soc;
    public double meterKwh;
    public String sessionId;
    public String userId;
    public String faultCode;
    public double lat;
    public double lon;

    public PileTelemetry() {
    }

    public boolean isCharging() {
        return "CHARGING".equalsIgnoreCase(status);
    }

    public boolean hasFault() {
        return "FAULT".equalsIgnoreCase(status) || (faultCode != null && !faultCode.isBlank());
    }
}
