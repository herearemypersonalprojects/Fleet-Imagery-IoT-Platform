
package fr.fleetvision.common.event;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

public record ImageAnalyzedEvent(

        String eventId,
        String correlationId,
        String sourceEventId,

        int schemaVersion,

        String vehicleId,
        String cameraId,

        String modelVersion,

        List<DetectedObject> detectedObjects,

        Instant capturedAt,
        Instant analyzedAt

) {

    public ImageAnalyzedEvent {

        Objects.requireNonNull(eventId, "eventId is required");
        Objects.requireNonNull(correlationId, "correlationId is required");
        Objects.requireNonNull(sourceEventId, "sourceEventId is required");
        Objects.requireNonNull(vehicleId, "vehicleId is required");
        Objects.requireNonNull(cameraId, "cameraId is required");
        Objects.requireNonNull(modelVersion, "modelVersion is required");
        Objects.requireNonNull(capturedAt, "capturedAt is required");
        Objects.requireNonNull(analyzedAt, "analyzedAt is required");

        if (schemaVersion < 1) {
            throw new IllegalArgumentException(
                    "schemaVersion must be positive");
        }

        detectedObjects = List.copyOf(
                Objects.requireNonNull(detectedObjects)
        );
    }
}
