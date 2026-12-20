package com.venu.kafkaproducer.controller;

import com.venu.kafkaproducer.service.KafkaProducerService;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
public class KafkaProducer {

    private final KafkaProducerService producerService;

    public KafkaProducer(KafkaProducerService producerService) {
        this.producerService = producerService;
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
}
