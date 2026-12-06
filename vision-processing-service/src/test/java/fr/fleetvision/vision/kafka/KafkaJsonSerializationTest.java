
package fr.fleetvision.vision.kafka;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.common.event.ImageCapturedEvent;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class KafkaJsonSerializationTest {

    @Test
    void shouldSerializeAndDeserializeWithoutJavaTypeHeaders() {

        var event = new ImageCapturedEvent(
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

        try (
                var serializer =
                        new JacksonJsonSerializer<ImageCapturedEvent>();

                var deserializer =
                        new JacksonJsonDeserializer<ImageCapturedEvent>()
        ) {

            serializer.configure(
                    Map.of(
                            "spring.json.add.type.headers",
                            false
                    ),
                    false
            );

            deserializer.configure(
                    Map.of(
                            "spring.json.value.default.type",
                            ImageCapturedEvent.class.getName(),

                            "spring.json.use.type.headers",
                            false,

                            "spring.json.trusted.packages",
                            "fr.fleetvision.common.event"
                    ),
                    false
            );

            var headers = new RecordHeaders();

            byte[] json = serializer.serialize(
                    KafkaTopics.IMAGE_CAPTURED,
                    headers,
                    event
            );

            assertNull(headers.lastHeader("__TypeId__"));

            var restoredEvent = deserializer.deserialize(
                    KafkaTopics.IMAGE_CAPTURED,
                    headers,
                    json
            );

            assertEquals(event, restoredEvent);
        }
    }
}
