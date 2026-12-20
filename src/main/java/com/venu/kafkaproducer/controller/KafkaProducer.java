package com.venu.kafkaproducer.controller;

import com.venu.kafkaproducer.dtos.EventDTO;
import com.venu.kafkaproducer.repository.DynamoDbTestRepository;
import com.venu.kafkaproducer.service.KafkaProducerService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
public class KafkaProducer {

    private final KafkaProducerService producerService;

    private final DynamoDbTestRepository dynamoDbTestRepository;

    public KafkaProducer(KafkaProducerService producerService ,DynamoDbTestRepository dynamoDbTestRepository) {
        this.producerService = producerService;
        this.dynamoDbTestRepository =dynamoDbTestRepository;
    }

    @GetMapping(path = "", produces = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<String> ping() {
        return ResponseEntity.status(200).body("success");
    }


    @PostMapping("/publish")
    public CompletableFuture<ResponseEntity<Map<String, String>>>
    publishMessage(@RequestBody String message) {

        return producerService.sendMessage(message)
                .thenApply(result ->
                        ResponseEntity.ok(Map.of(
                                "status", "SUCCESS",
                                "message", "Published successfully",
                                "topic",
                                result.getRecordMetadata().topic(),
                                "partition",
                                String.valueOf(
                                        result.getRecordMetadata().partition()),
                                "offset",
                                String.valueOf(
                                        result.getRecordMetadata().offset())
                        )));
    }

    @PostMapping(path = "/publish/test")
    public ResponseEntity<String> receiveWebhook(@RequestBody EventDTO eventDTO , HttpServletRequest request) {

        try {

            String source  = request.getRemoteAddr().isBlank() ? request.getRemoteAddr() : "unknown";
            dynamoDbTestRepository.save(source,eventDTO.eventId(), eventDTO.eventType(), eventDTO.message());

            return ResponseEntity.ok("Webhook stored successfully");

        } catch (ConditionalCheckFailedException ex) {

            return ResponseEntity.ok("Webhook already received");

        } catch (Exception ex) {

            return ResponseEntity
                    .status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body("Unable to store webhook");
        }
    }
}
