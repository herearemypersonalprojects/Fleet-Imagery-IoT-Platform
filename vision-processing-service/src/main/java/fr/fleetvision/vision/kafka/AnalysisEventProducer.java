
package fr.fleetvision.vision.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageAnalyzedEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class AnalysisEventProducer {

    private static final Logger log =
            LoggerFactory.getLogger(AnalysisEventProducer.class);

    private final KafkaTemplate<String, ImageAnalyzedEvent>
            kafkaTemplate;

    public AnalysisEventProducer(
            KafkaTemplate<String, ImageAnalyzedEvent> kafkaTemplate) {

        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<
            SendResult<String, ImageAnalyzedEvent>>
    publish(ImageAnalyzedEvent event) {

        return kafkaTemplate.send(
                KafkaTopics.IMAGE_ANALYZED,
                event.vehicleId(),
                event
        ).whenComplete((result, error) -> {

            if (error != null) {

                log.error(
                        "Analysis publication failed: eventId={}",
                        event.eventId(),
                        error
                );

            } else {

                var metadata = result.getRecordMetadata();

                log.info(
                        "Analysis published: eventId={}, topic={}, partition={}, offset={}",
                        event.eventId(),
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );
            }
        });
    }
}
