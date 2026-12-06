
package fr.fleetvision.vision.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageCapturedEvent;

import fr.fleetvision.vision.exception.ImageAnalysisException;
import fr.fleetvision.vision.service.ImageAnalysisService;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class ImageEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(ImageEventConsumer.class);

    private final ImageAnalysisService service;

    public ImageEventConsumer(ImageAnalysisService service) {
        this.service = service;
    }

    @KafkaListener(topics = KafkaTopics.IMAGE_CAPTURED)
    public void consume(
            ConsumerRecord<String, ImageCapturedEvent> record) {

        var event = record.value();

        if (event == null) {
            throw new ImageAnalysisException(
                    "Unexpected null image capture event"
            );
        }

        log.info(
                "Event received: key={}, partition={}, offset={}, eventId={}",
                record.key(),
                record.partition(),
                record.offset(),
                event.eventId()
        );

        try {

            var result = service.analyze(event)
                    .get(20, TimeUnit.SECONDS);

            log.info(
                    "Processing successful: sourceEventId={}, resultEventId={}",
                    event.eventId(),
                    result.eventId()
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new ImageAnalysisException(
                    "Image processing interrupted",
                    exception
            );

        } catch (ExecutionException | TimeoutException exception) {

            throw new ImageAnalysisException(
                    "Unable to confirm processing of event "
                            + event.eventId(),
                    exception
            );
        }
    }
}
