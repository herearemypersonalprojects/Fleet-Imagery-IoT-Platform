
package fr.fleetvision.vision.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageAnalyzedEvent;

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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AnalysisEventProducerTest {

    @Mock
    private KafkaTemplate<String, ImageAnalyzedEvent>
            kafkaTemplate;

    @Mock
    private SendResult<String, ImageAnalyzedEvent> sendResult;

    @Mock
    private RecordMetadata metadata;

    private AnalysisEventProducer producer;

    @BeforeEach
    void setUp() {
        producer = new AnalysisEventProducer(kafkaTemplate);
    }

    @Test
    void shouldPublishAnalysisEvent() {

        var event = createEvent();

        when(sendResult.getRecordMetadata())
                .thenReturn(metadata);

        when(kafkaTemplate.send(
                KafkaTopics.IMAGE_ANALYZED,
                event.vehicleId(),
                event
        )).thenReturn(
                CompletableFuture.completedFuture(sendResult)
        );

        assertSame(
                sendResult,
                producer.publish(event).join()
        );

        verify(kafkaTemplate).send(
                KafkaTopics.IMAGE_ANALYZED,
                event.vehicleId(),
                event
        );
    }

    @Test
    void shouldPropagatePublicationFailure() {

        var event = createEvent();

        when(kafkaTemplate.send(
                KafkaTopics.IMAGE_ANALYZED,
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
                TimeoutException.class,
                exception.getCause()
        );
    }

    private ImageAnalyzedEvent createEvent() {

        var now = Instant.now();

        return new ImageAnalyzedEvent(
                "evt-002",
                "corr-001",
                "evt-001",
                1,
                "VEHICLE-001",
                "CAM-001",
                "simulated-model-v1",
                List.of(),
                now,
                now
        );
    }
}
