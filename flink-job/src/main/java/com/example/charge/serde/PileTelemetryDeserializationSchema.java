package com.example.charge.serde;

import com.example.charge.model.PileTelemetry;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.UUID;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

public class PileTelemetryDeserializationSchema implements DeserializationSchema<PileTelemetry> {
    private static final long serialVersionUID = 1L;

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public PileTelemetry deserialize(byte[] message) throws IOException {
        PileTelemetry event = MAPPER.readValue(message, PileTelemetry.class);
        if (event.eventId == null || event.eventId.isBlank()) {
            event.eventId = UUID.randomUUID().toString();
        }
        if (event.eventTimeMillis <= 0) {
            event.eventTimeMillis = System.currentTimeMillis();
        }
        if (event.status == null || event.status.isBlank()) {
            event.status = "UNKNOWN";
        }
        return event;
    }

    @Override
    public boolean isEndOfStream(PileTelemetry nextElement) {
        return false;
    }

    @Override
    public TypeInformation<PileTelemetry> getProducedType() {
        return TypeInformation.of(PileTelemetry.class);
    }
}
