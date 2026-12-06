
package fr.fleetvision.ingestion.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.ingestion.exception.KafkaPublicationException;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ImageEventProducerTest {

    @Mock
    private KafkaTemplate<String, ImageCapturedEvent> kafkaTemplate;

    @Mock
    private SendResult<String, ImageCapturedEvent> sendResult;

    @Mock
    private RecordMetadata metadata;

    private ImageEventProducer producer;

    @BeforeEach
    void setUp() {
        producer = new ImageEventProducer(kafkaTemplate);
    }

    @Test
    void shouldPublishEventWithVehicleIdAsKey() {

        var event = createEvent();

        when(sendResult.getRecordMetadata())
                .thenReturn(metadata);

        when(kafkaTemplate.send(
                KafkaTopics.IMAGE_CAPTURED,
                event.vehicleId(),
                event
        )).thenReturn(
                CompletableFuture.completedFuture(sendResult)
        );

        var result = producer.publish(event).join();

        assertSame(sendResult, result);

        verify(kafkaTemplate).send(
                KafkaTopics.IMAGE_CAPTURED,
                "VEHICLE-001",
                event
        );
    }

    @Test
    void shouldHandleAsynchronousFailure() {

        var event = createEvent();

        when(kafkaTemplate.send(
                KafkaTopics.IMAGE_CAPTURED,
                event.vehicleId(),
                event
        )).thenReturn(
                CompletableFuture.failedFuture(
                        new TimeoutException("Broker timeout")
                )
        );

        var exception = assertThrows(
                CompletionException.class,
                () -> producer.publish(event).join()
        );

        assertInstanceOf(
                KafkaPublicationException.class,
                exception.getCause()
        );
    }

    @Test
    void shouldHandleSynchronousFailure() {

        var event = createEvent();

        when(kafkaTemplate.send(
                KafkaTopics.IMAGE_CAPTURED,
                event.vehicleId(),
                event
        )).thenThrow(
                new TimeoutException("Metadata unavailable")
        );

        var exception = assertThrows(
                CompletionException.class,
                () -> producer.publish(event).join()
        );

        assertInstanceOf(
                KafkaPublicationException.class,
                exception.getCause()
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
