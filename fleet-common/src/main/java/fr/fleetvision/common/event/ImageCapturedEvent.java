
package fr.fleetvision.common.event;

import java.time.Instant;
import java.util.Objects;

public record ImageCapturedEvent(

        String eventId,
        String correlationId,
        int schemaVersion,

        String vehicleId,
        String cameraId,
        String imageUrl,

        double latitude,
        double longitude,

        Instant capturedAt

) {

    public ImageCapturedEvent {

        Objects.requireNonNull(eventId, "eventId is required");
        Objects.requireNonNull(correlationId, "correlationId is required");
        Objects.requireNonNull(vehicleId, "vehicleId is required");
        Objects.requireNonNull(cameraId, "cameraId is required");
        Objects.requireNonNull(imageUrl, "imageUrl is required");
        Objects.requireNonNull(capturedAt, "capturedAt is required");

        if (schemaVersion < 1) {
            throw new IllegalArgumentException(
                    "schemaVersion must be positive");
        }

        if (!Double.isFinite(latitude)
                || latitude < -90 || latitude > 90) {

            throw new IllegalArgumentException(
                    "Invalid latitude");
        }

        if (!Double.isFinite(longitude)
                || longitude < -180 || longitude > 180) {

            throw new IllegalArgumentException(
                    "Invalid longitude");
        }
    }
}
