
package fr.fleetvision.ingestion.controller;

import fr.fleetvision.ingestion.dto.ImageCaptureRequest;
import fr.fleetvision.ingestion.dto.ImageCaptureResponse;
import fr.fleetvision.ingestion.exception.KafkaPublicationException;
import fr.fleetvision.ingestion.service.ImageCaptureService;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(ImageCaptureController.class)
class ImageCaptureControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ImageCaptureService service;

    private static final String VALID_REQUEST = """
            {
                "vehicleId": "VEHICLE-001",
                "cameraId": "CAM-001",
                "imageUrl": "https://example.com/image.jpg",
                "latitude": 48.8566,
                "longitude": 2.3522,
                "capturedAt": "2026-01-01T10:00:00Z"
            }
            """;

    @Test
    void shouldReturnAccepted() throws Exception {

        when(service.capture(any(ImageCaptureRequest.class)))
                .thenReturn(
                        CompletableFuture.completedFuture(
                                new ImageCaptureResponse(
                                        "evt-001",
                                        "corr-001",
                                        "ACCEPTED"
                                )
                        )
                );

        var result = mockMvc.perform(
                        post("/api/v1/images")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(VALID_REQUEST)
                )
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-001"))
                .andExpect(jsonPath("$.correlationId").value("corr-001"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));
    }

    @Test
    void shouldRejectMissingVehicleId() throws Exception {

        var invalidRequest = VALID_REQUEST.replace(
                "VEHICLE-001", ""
        );

        mockMvc.perform(
                        post("/api/v1/images")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(invalidRequest)
                )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.vehicleId").exists());

        verifyNoInteractions(service);
    }

    @Test
    void shouldRejectInvalidLatitude() throws Exception {

        var invalidRequest = VALID_REQUEST.replace(
                "48.8566", "120.0"
        );

        mockMvc.perform(
                        post("/api/v1/images")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(invalidRequest)
                )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.latitude").exists());

        verifyNoInteractions(service);
    }

    @Test
    void shouldRejectMalformedJson() throws Exception {

        mockMvc.perform(
                        post("/api/v1/images")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{invalid-json")
                )
                .andExpect(status().isBadRequest());

        verifyNoInteractions(service);
    }

    @Test
    void shouldReturn503WhenKafkaPublicationFails()
            throws Exception {

        when(service.capture(any(ImageCaptureRequest.class)))
                .thenReturn(
                        CompletableFuture.failedFuture(
                                new KafkaPublicationException(
                                        "Kafka unavailable",
                                        new RuntimeException("Timeout")
                                )
                        )
                );

        var result = mockMvc.perform(
                        post("/api/v1/images")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(VALID_REQUEST)
                )
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isServiceUnavailable())
                .andExpect(
                        jsonPath("$.title")
                                .value("Kafka publication failed")
                );
    }
}
