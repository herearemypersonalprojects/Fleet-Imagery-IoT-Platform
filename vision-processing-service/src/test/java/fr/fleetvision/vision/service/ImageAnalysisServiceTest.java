
package fr.fleetvision.vision.service;

import fr.fleetvision.common.event.DetectedObject;
import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.common.event.ImageAnalyzedEvent;

import fr.fleetvision.vision.exception.ImageAnalysisException;
import fr.fleetvision.vision.kafka.AnalysisEventProducer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

@ExtendWith(MockitoExtension.class)
class ImageAnalysisServiceTest {

    @Mock
    private VisionEngine visionEngine;

    @Mock
    private AnalysisEventProducer producer;

    private ImageAnalysisService service;

    @BeforeEach
    void setUp() {

        service = new ImageAnalysisService(
                visionEngine,
                producer
        );
    }

    @Test
    void shouldAnalyzeAndPublishEvent() {

        var capturedEvent = createCapturedEvent();

        var objects = List.of(
                new DetectedObject(
                        "vehicle",
                        0.98,
                        0.1,
                        0.2,
                        0.5,
                        0.8
                )
        );

        when(visionEngine.analyze(capturedEvent.imageUrl()))
                .thenReturn(objects);

        when(visionEngine.modelVersion())
                .thenReturn("test-model-v1");

        when(producer.publish(any(ImageAnalyzedEvent.class)))
                .thenReturn(
                        CompletableFuture.completedFuture(null)
                );

        var result = service.analyze(capturedEvent).join();

        var captor = ArgumentCaptor.forClass(
                ImageAnalyzedEvent.class
        );

        verify(producer).publish(captor.capture());

        var publishedEvent = captor.getValue();

        assertEquals(
                capturedEvent.eventId(),
                publishedEvent.sourceEventId()
        );

        assertEquals(
                capturedEvent.correlationId(),
                publishedEvent.correlationId()
        );

        assertEquals(
                capturedEvent.vehicleId(),
                publishedEvent.vehicleId()
        );

        assertEquals(
                capturedEvent.cameraId(),
                publishedEvent.cameraId()
        );

        assertEquals(
                capturedEvent.capturedAt(),
                publishedEvent.capturedAt()
        );

        assertNotEquals(
                capturedEvent.eventId(),
                publishedEvent.eventId()
        );

        assertEquals(1, publishedEvent.schemaVersion());

        assertEquals(
                "test-model-v1",
                publishedEvent.modelVersion()
        );

        assertEquals(objects, publishedEvent.detectedObjects());

        assertEquals(publishedEvent, result);
    }

    @Test
    void shouldWaitForPublicationConfirmation() {

        var capturedEvent = createCapturedEvent();

        var publication =
                new CompletableFuture<
                        SendResult<String, ImageAnalyzedEvent>>();

        when(visionEngine.analyze(capturedEvent.imageUrl()))
                .thenReturn(List.of());

        when(visionEngine.modelVersion())
                .thenReturn("test-model-v1");

        when(producer.publish(any(ImageAnalyzedEvent.class)))
                .thenReturn(publication);

        var future = service.analyze(capturedEvent);

        assertFalse(future.isDone());

        publication.complete(null);

        assertTrue(future.isDone());

        assertNotNull(future.join());
    }

    @Test
    void shouldPropagateVisionEngineFailure() {

        var capturedEvent = createCapturedEvent();

        when(visionEngine.analyze(capturedEvent.imageUrl()))
                .thenThrow(
                        new RuntimeException("Inference failed")
                );

        assertThrows(
                ImageAnalysisException.class,
                () -> service.analyze(capturedEvent)
        );

        verifyNoInteractions(producer);
    }

    @Test
    void shouldPropagatePublicationFailure() {

        var capturedEvent = createCapturedEvent();

        when(visionEngine.analyze(capturedEvent.imageUrl()))
                .thenReturn(List.of());

        when(visionEngine.modelVersion())
                .thenReturn("test-model-v1");

        var failure = new RuntimeException(
                "Kafka unavailable"
        );

        when(producer.publish(any(ImageAnalyzedEvent.class)))
                .thenReturn(
                        CompletableFuture.failedFuture(failure)
                );

        var exception = assertThrows(
                CompletionException.class,
                () -> service.analyze(capturedEvent).join()
        );

        assertSame(failure, exception.getCause());
    }

    private ImageCapturedEvent createCapturedEvent() {

        return new ImageCapturedEvent(
                "evt-001",
                "corr-001",
                1,
                "VEHICLE-001",
                "CAM-001",
                "https://example.com/image.jpg",
                48.8566,
                2.3522,
                Instant.parse("2026-01-01T10:00:00Z")
        );
    }
}
