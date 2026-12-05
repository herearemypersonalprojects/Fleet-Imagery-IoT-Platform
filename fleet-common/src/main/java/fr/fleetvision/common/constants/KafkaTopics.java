package fr.fleetvision.common.constants;

public final class KafkaTopics {

    public static final String IMAGE_CAPTURED =
            "fleet.images.captured";

    public static final String IMAGE_ANALYZED =
            "fleet.images.analyzed";

    public static final String IMAGE_CAPTURED_DLT =
            "fleet.images.captured.DLT";

    private KafkaTopics() {
    }
}