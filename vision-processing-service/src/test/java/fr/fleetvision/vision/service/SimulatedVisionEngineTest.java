
package fr.fleetvision.vision.service;

import fr.fleetvision.common.event.DetectedObject;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SimulatedVisionEngineTest {

    private final SimulatedVisionEngine engine =
            new SimulatedVisionEngine();

    @Test
    void shouldDetectThreeObjects() {

        var objects = engine.analyze(
                "https://example.com/image.jpg"
        );

        assertEquals(3, objects.size());

        var labels = objects.stream()
                .map(DetectedObject::label)
                .toList();

        assertTrue(labels.contains("vehicle"));
        assertTrue(labels.contains("pedestrian"));
        assertTrue(labels.contains("traffic_sign"));
    }

    @Test
    void shouldReturnValidConfidenceScores() {

        var objects = engine.analyze(
                "https://example.com/image.jpg"
        );

        assertTrue(
                objects.stream().allMatch(
                        object -> object.confidence() >= 0
                                && object.confidence() <= 1
                )
        );
    }

    @Test
    void shouldReturnModelVersion() {

        assertEquals(
                "simulated-model-v2",
                engine.modelVersion()
        );
    }
}
