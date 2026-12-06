
package fr.fleetvision.ingestion.service;

import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.ingestion.dto.ImageCaptureRequest;
import fr.fleetvision.ingestion.dto.ImageCaptureResponse;
import fr.fleetvision.ingestion.kafka.ImageEventProducer;

import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class ImageCaptureService {

    private static final int SCHEMA_VERSION = 1;

    private final ImageEventProducer producer;

    public ImageCaptureService(ImageEventProducer producer) {
        this.producer = producer;
    }

    public CompletableFuture<ImageCaptureResponse> capture(
            ImageCaptureRequest request) {

        String eventId = UUID.randomUUID().toString();
        String correlationId = UUID.randomUUID().toString();

        var event = new ImageCapturedEvent(
                eventId,
                correlationId,
                SCHEMA_VERSION,
                request.vehicleId(),
                request.cameraId(),
                request.imageUrl(),
                request.latitude(),
                request.longitude(),
                request.capturedAt()
        );

        return producer.publish(event)
                .thenApply(result ->
                        new ImageCaptureResponse(
                                eventId,
                                correlationId,
                                "ACCEPTED"
                        )
                );
    }
}
