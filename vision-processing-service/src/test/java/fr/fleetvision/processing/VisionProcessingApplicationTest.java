package fr.fleetvision.processing;

import fr.fleetvision.common.constants.KafkaTopics;
import fr.fleetvision.vision.kafka.AnalysisEventProducer;
import fr.fleetvision.vision.kafka.ImageEventConsumer;
import fr.fleetvision.vision.service.ImageAnalysisService;
import fr.fleetvision.vision.service.SimulatedVisionEngine;
import fr.fleetvision.vision.service.VisionEngine;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        classes = VisionProcessingApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.kafka.listener.auto-startup=false",
                "spring.kafka.admin.auto-create=false",
                "spring.kafka.bootstrap-servers=localhost:1",
                "fleet.vision.engine=simulated"
        }
)
class VisionProcessingApplicationTest {

    @Autowired
    private ApplicationContext context;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Test
    void shouldRegisterImageProcessingPipelineWithoutStartingKafkaListener() {

        assertThat(context.getBean(ImageEventConsumer.class)).isNotNull();
        assertThat(context.getBean(ImageAnalysisService.class)).isNotNull();
        assertThat(context.getBean(AnalysisEventProducer.class)).isNotNull();
        assertThat(context.getBean(VisionEngine.class))
                .isInstanceOf(SimulatedVisionEngine.class);

        assertThat(listenerRegistry.getListenerContainers())
                .singleElement()
                .satisfies(container -> {
                    assertThat(container.getContainerProperties().getTopics())
                            .containsExactly(KafkaTopics.IMAGE_CAPTURED);
                    assertThat(container.isRunning()).isFalse();
                });
    }
}
