
package fr.fleetvision.vision.service;

import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.common.event.ImageAnalyzedEvent;

import fr.fleetvision.vision.exception.ImageAnalysisException;
import fr.fleetvision.vision.kafka.AnalysisEventProducer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class ImageAnalysisService {

    private static final Logger log =
            LoggerFactory.getLogger(ImageAnalysisService.class);

    private static final int SCHEMA_VERSION = 1;

    private final VisionEngine visionEngine;

    private final AnalysisEventProducer producer;

    public ImageAnalysisService(
            VisionEngine visionEngine,
            AnalysisEventProducer producer) {

        this.visionEngine = visionEngine;
        this.producer = producer;
    }

    public CompletableFuture<ImageAnalyzedEvent> analyze(
            ImageCapturedEvent capturedEvent) {

        log.info(
                "Analyzing image: eventId={}, correlationId={}, vehicleId={}",
                capturedEvent.eventId(),
                capturedEvent.correlationId(),
                capturedEvent.vehicleId()
        );

        try {

            var detectedObjects = visionEngine.analyze(
                    capturedEvent.imageUrl()
            );

            var analyzedEvent = new ImageAnalyzedEvent(

                    UUID.randomUUID().toString(),

                    capturedEvent.correlationId(),

                    capturedEvent.eventId(),

                    SCHEMA_VERSION,

                    capturedEvent.vehicleId(),

                    capturedEvent.cameraId(),

                    visionEngine.modelVersion(),

                    detectedObjects,

                    capturedEvent.capturedAt(),

                    Instant.now()
            );

            log.info(
                    "Analysis completed: sourceEventId={}, detectedObjects={}, modelVersion={}",
                    capturedEvent.eventId(),
                    detectedObjects.size(),
                    analyzedEvent.modelVersion()
            );

            return producer.publish(analyzedEvent)
                    .thenApply(result -> analyzedEvent);

        } catch (RuntimeException exception) {

            throw new ImageAnalysisException(
                    "Image analysis or publication failed for event "
                            + capturedEvent.eventId(),
                    exception
            );
        }
    }
}
