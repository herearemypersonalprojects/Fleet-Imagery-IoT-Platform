package fr.fleetvision.processing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "fr.fleetvision.vision")
public class VisionProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(VisionProcessingApplication.class, args);
    }
}
