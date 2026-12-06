
package fr.fleetvision.vision.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.common.event.ImageAnalyzedEvent;

import fr.fleetvision.vision.exception.ImageAnalysisException;
import fr.fleetvision.vision.service.ImageAnalysisService;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ImageEventConsumerTest {

    @Mock
    private ImageAnalysisService service;

    private ImageEventConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new ImageEventConsumer(service);
    }

    @Test
    void shouldProcessReceivedEvent() {

        var event = createEvent();

        var analyzed = new ImageAnalyzedEvent(
                "evt-002",
                event.correlationId(),
                event.eventId(),
                1,
                event.vehicleId(),
                event.cameraId(),
                "simulated-model-v1",
                List.of(),
                event.capturedAt(),
                Instant.now()
        );

        when(service.analyze(event))
                .thenReturn(
                        CompletableFuture.completedFuture(analyzed)
                );

        assertDoesNotThrow(
                () -> consumer.consume(createRecord(event))
        );

        verify(service).analyze(event);
    }

    @Test
    void shouldThrowExceptionWhenProcessingFails() {

        var event = createEvent();

        when(service.analyze(event))
                .thenReturn(
                        CompletableFuture.failedFuture(
                                new RuntimeException("Kafka failure")
                        )
                );

        assertThrows(
                ImageAnalysisException.class,
                () -> consumer.consume(createRecord(event))
        );
    }

    @Test
    void shouldRejectNullEvent() {

        assertThrows(
                ImageAnalysisException.class,
                () -> consumer.consume(createRecord(null))
        );

        verifyNoInteractions(service);
    }

    private ConsumerRecord<String, ImageCapturedEvent>
    createRecord(ImageCapturedEvent event) {

        return new ConsumerRecord<>(
                KafkaTopics.IMAGE_CAPTURED,
                0,
                10L,
                "VEHICLE-001",
                event
        );
    }

    private ImageCapturedEvent createEvent() {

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
