
package fr.fleetvision.common.event;

import java.util.Objects;

public record DetectedObject(

        String label,
        double confidence,

        double xMin,
        double yMin,
        double xMax,
        double yMax

) {

    public DetectedObject {

        Objects.requireNonNull(label, "label is required");

        if (label.isBlank()) {
            throw new IllegalArgumentException(
                    "label must not be blank");
        }

        if (!Double.isFinite(confidence)
                || confidence < 0 || confidence > 1) {

            throw new IllegalArgumentException(
                    "Invalid confidence score");
        }

        if (!Double.isFinite(xMin)
                || !Double.isFinite(yMin)
                || !Double.isFinite(xMax)
                || !Double.isFinite(yMax)
                || xMin < 0 || yMin < 0
                || xMax > 1 || yMax > 1
                || xMin >= xMax || yMin >= yMax) {

            throw new IllegalArgumentException(
                    "Invalid bounding box");
        }
    }
}
