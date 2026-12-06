
package fr.fleetvision.ingestion.controller;

import fr.fleetvision.ingestion.dto.ImageCaptureRequest;
import fr.fleetvision.ingestion.dto.ImageCaptureResponse;
import fr.fleetvision.ingestion.service.ImageCaptureService;

import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/v1/images")
public class ImageCaptureController {

    private final ImageCaptureService service;

    public ImageCaptureController(ImageCaptureService service) {
        this.service = service;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<ImageCaptureResponse>>
    capture(@Valid @RequestBody ImageCaptureRequest request) {

        return service.capture(request)
                .thenApply(response ->
                        ResponseEntity.accepted().body(response)
                );
    }
}
