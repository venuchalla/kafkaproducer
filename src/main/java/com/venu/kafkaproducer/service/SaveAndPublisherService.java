package com.venu.kafkaproducer.service;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import com.venu.kafkaproducer.repository.DynamoDbTestRepository;
import org.springframework.stereotype.Service;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

@Service
public class SaveAndPublisherService {

    private DynamoDbTestRepository dynamoDbTestRepository;
    private final KafkaProducerService kafkaProducer;

    public SaveAndPublisherService(
            DynamoDbTestRepository repository,
            KafkaProducerService kafkaProducer) {

        this.dynamoDbTestRepository = repository;
        this.kafkaProducer = kafkaProducer;
    }

    public CompletableFuture<Void> publishEvent(String eventId) {

        Map<String, AttributeValue> event =
                dynamoDbTestRepository.findById(eventId);

        if (event == null || event.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "Event not found: " + eventId));
        }

        String status = event.get("status").s();

        if (!"PENDING".equals(status)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "Event is not pending: " + eventId));
        }

        String payload = event.get("payload").s();

        return kafkaProducer.publish(eventId, payload)
                .thenAccept(result -> {
                    System.out.println(
                            "Kafka acknowledged event: " + eventId);
                });
    }
}