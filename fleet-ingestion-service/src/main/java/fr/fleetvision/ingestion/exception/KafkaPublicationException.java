package fr.fleetvision.ingestion.exception;

public class KafkaPublicationException extends RuntimeException {

    public KafkaPublicationException(String message, Throwable cause) {
        super(message, cause);
    }
}