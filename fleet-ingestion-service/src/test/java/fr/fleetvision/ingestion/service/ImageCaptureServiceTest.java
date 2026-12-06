
package fr.fleetvision.ingestion.service;

import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.ingestion.dto.ImageCaptureRequest;
import fr.fleetvision.ingestion.exception.KafkaPublicationException;
import fr.fleetvision.ingestion.kafka.ImageEventProducer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.any;

@ExtendWith(MockitoExtension.class)
class ImageCaptureServiceTest {

    @Mock
    private ImageEventProducer producer;

    private ImageCaptureService service;

    @BeforeEach
    void setUp() {
        service = new ImageCaptureService(producer);
    }

    @Test
    void shouldCreateAndPublishEvent() {

        var request = createRequest();

        when(producer.publish(any(ImageCapturedEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        var response = service.capture(request).join();

        var captor = ArgumentCaptor.forClass(
                ImageCapturedEvent.class
        );

        verify(producer).publish(captor.capture());

        var event = captor.getValue();

        assertNotNull(event.eventId());
        assertNotNull(event.correlationId());

        assertEquals(1, event.schemaVersion());

        assertEquals(request.vehicleId(), event.vehicleId());
        assertEquals(request.cameraId(), event.cameraId());
        assertEquals(request.imageUrl(), event.imageUrl());
        assertEquals(request.latitude().doubleValue(), event.latitude());
        assertEquals(request.longitude().doubleValue(), event.longitude());
        assertEquals(request.capturedAt(), event.capturedAt());

        assertEquals(event.eventId(), response.eventId());
        assertEquals(event.correlationId(), response.correlationId());
        assertEquals("ACCEPTED", response.status());
    }

    @Test
    void shouldWaitForKafkaAcknowledgement() {

        var pendingPublication =
                new CompletableFuture<
                        SendResult<String, ImageCapturedEvent>>();

        when(producer.publish(any(ImageCapturedEvent.class)))
                .thenReturn(pendingPublication);

        var responseFuture = service.capture(createRequest());

        assertFalse(responseFuture.isDone());

        pendingPublication.complete(null);

        assertEquals(
                "ACCEPTED",
                responseFuture.join().status()
        );
    }

    @Test
    void shouldPropagatePublicationFailure() {

        var failure = new KafkaPublicationException(
                "Kafka unavailable",
                new RuntimeException("Timeout")
        );

        when(producer.publish(any(ImageCapturedEvent.class)))
                .thenReturn(
                        CompletableFuture.failedFuture(failure)
                );

        var exception = assertThrows(
                CompletionException.class,
                () -> service.capture(createRequest()).join()
        );

        assertSame(failure, exception.getCause());
    }

    private ImageCaptureRequest createRequest() {

        return new ImageCaptureRequest(
                "VEHICLE-001",
                "CAM-001",
                "https://example.com/image.jpg",
                48.8566,
                2.3522,
                Instant.parse("2026-01-01T10:00:00Z")
        );
    }
}
