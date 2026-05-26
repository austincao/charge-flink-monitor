package com.example.charge.model;

import java.io.Serializable;

public class PileAlert implements Serializable {
    private static final long serialVersionUID = 1L;

    public String alertId;
    public long alertTimeMillis;
    public String stationId;
    public String pileId;
    public String severity;
    public String alertType;
    public String message;
    public double value;
    public double threshold;
    public String sourceEventId;

    public PileAlert() {
    }

    public static PileAlert of(
            String alertId,
            long alertTimeMillis,
            String stationId,
            String pileId,
            String severity,
            String alertType,
            String message,
            double value,
            double threshold,
            String sourceEventId) {
        PileAlert alert = new PileAlert();
        alert.alertId = alertId;
        alert.alertTimeMillis = alertTimeMillis;
        alert.stationId = stationId;
        alert.pileId = pileId;
        alert.severity = severity;
        alert.alertType = alertType;
        alert.message = message;
        alert.value = value;
        alert.threshold = threshold;
        alert.sourceEventId = sourceEventId;
        return alert;
    }
}
