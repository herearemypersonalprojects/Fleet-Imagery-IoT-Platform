
package fr.fleetvision.vision.service;

import fr.fleetvision.common.event.DetectedObject;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@ConditionalOnProperty(
        prefix = "fleet.vision",
        name = "engine",
        havingValue = "simulated",
        matchIfMissing = true
)
public class SimulatedVisionEngine implements VisionEngine {

    @Override
    public List<DetectedObject> analyze(String imageUrl) {

        return List.of(

                new DetectedObject(
                        "vehicle",
                        0.99,
                        0.10,
                        0.30,
                        0.45,
                        0.85
                ),

                new DetectedObject(
                        "pedestrian",
                        0.94,
                        0.60,
                        0.25,
                        0.75,
                        0.90
                ),

                new DetectedObject(
                        "traffic_sign",
                        0.91,
                        0.80,
                        0.10,
                        0.90,
                        0.30
                )
        );
    }

    @Override
    public String modelVersion() {
        return "simulated-model-v2";
    }
}
