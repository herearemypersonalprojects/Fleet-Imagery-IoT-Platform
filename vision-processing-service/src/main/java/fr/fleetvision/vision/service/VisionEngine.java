
package fr.fleetvision.vision.service;

import fr.fleetvision.common.event.DetectedObject;

import java.util.List;

public interface VisionEngine {

    List<DetectedObject> analyze(String imageUrl);

    String modelVersion();
}
