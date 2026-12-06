package fr.fleetvision.vision.exception;

public class ImageAnalysisException extends RuntimeException {

    public ImageAnalysisException(String message) {
        super(message);
    }

    public ImageAnalysisException(
            String message,
            Throwable cause) {

        super(message, cause);
    }
}