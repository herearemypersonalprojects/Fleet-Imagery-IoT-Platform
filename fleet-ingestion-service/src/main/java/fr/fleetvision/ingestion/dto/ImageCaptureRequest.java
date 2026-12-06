
package fr.fleetvision.ingestion.dto;

import jakarta.validation.constraints.*;

import java.time.Instant;

public record ImageCaptureRequest(

        @NotBlank(message = "Vehicle ID is required")
        @Size(max = 100)
        String vehicleId,

        @NotBlank(message = "Camera ID is required")
        @Size(max = 100)
        String cameraId,

        @NotBlank(message = "Image URL is required")
        @Size(max = 2048)
        @Pattern(
                regexp = "^https?://\\S+$",
                message = "Image URL must use HTTP or HTTPS"
        )
        String imageUrl,

        @NotNull(message = "Latitude is required")
        @DecimalMin("-90.0")
        @DecimalMax("90.0")
        Double latitude,

        @NotNull(message = "Longitude is required")
        @DecimalMin("-180.0")
        @DecimalMax("180.0")
        Double longitude,

        @NotNull(message = "Capture timestamp is required")
        @PastOrPresent
        Instant capturedAt

) {
}
