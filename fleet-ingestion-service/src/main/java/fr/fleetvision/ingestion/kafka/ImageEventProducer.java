
package fr.fleetvision.ingestion.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageCapturedEvent;
import fr.fleetvision.ingestion.exception.KafkaPublicationException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class ImageEventProducer {

    private static final Logger log =
            LoggerFactory.getLogger(ImageEventProducer.class);

    private final KafkaTemplate<String, ImageCapturedEvent> kafkaTemplate;

    public ImageEventProducer(
            KafkaTemplate<String, ImageCapturedEvent> kafkaTemplate) {

        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, ImageCapturedEvent>>
    publish(ImageCapturedEvent event) {

        log.info(
                "Publishing eventId={}, correlationId={}, vehicleId={}",
                event.eventId(),
                event.correlationId(),
                event.vehicleId()
        );

        try {
            return kafkaTemplate.send(
                    KafkaTopics.IMAGE_CAPTURED,
                    event.vehicleId(),
                    event
            ).handle((result, error) -> {

                if (error != null) {
                    throw publicationFailure(event, error);
                }

                var metadata = result.getRecordMetadata();

                log.info(
                        "Event published: eventId={}, topic={}, partition={}, offset={}",
                        event.eventId(),
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );

                return result;
            });

        } catch (RuntimeException exception) {

            return CompletableFuture.failedFuture(
                    publicationFailure(event, exception)
            );
        }
    }

    private KafkaPublicationException publicationFailure(
            ImageCapturedEvent event,
            Throwable error) {

        log.error(
                "Kafka publication failed: eventId={}, correlationId={}",
                event.eventId(),
                event.correlationId(),
                error
        );

        return new KafkaPublicationException(
                "Unable to confirm publication of image capture event",
                error
        );
    }
}
