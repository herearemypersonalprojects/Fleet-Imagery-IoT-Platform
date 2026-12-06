
package fr.fleetvision.ingestion.dto;

public record ImageCaptureResponse(

        String eventId,
        String correlationId,
        String status

) {
}
