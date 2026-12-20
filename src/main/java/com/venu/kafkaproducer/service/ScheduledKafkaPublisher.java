package com.venu.kafkaproducer.service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.venu.kafkaproducer.repository.DynamoDbTestRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

@Service
public class ScheduledKafkaPublisher {

    private final DynamoDbTestRepository repository;
    private final KafkaProducerService kafkaProducer;
    private final KafkaAvailabilityService kafkaHealth;

    @Value("${app.kafka.publisher.enabled:true}")
    private boolean enabled;

    @Value("${app.kafka.publisher.batch-size:25}")
    private int batchSize;

    public ScheduledKafkaPublisher(
            DynamoDbTestRepository repository,
            KafkaProducerService kafkaProducer,
            KafkaAvailabilityService kafkaHealth) {

        this.repository = repository;
        this.kafkaProducer = kafkaProducer;
        this.kafkaHealth = kafkaHealth;
    }

    @Scheduled(
        fixedDelayString =
            "${app.kafka.publisher.interval-ms:10000}"
    )
    public void publishPendingEvents() {

        if (!enabled) {
            return;
        }

        // Check Kafka before processing
        if (!kafkaHealth.checkAvailability()) {

            System.out.println(
                "Kafka unavailable. Publishing paused."
            );

            return;
        }

        List<Map<String, AttributeValue>> events;

        try {
            events = repository.findPending(batchSize);
        } catch (Exception ex) {
            System.err.println(
                "Unable to read pending events: "
                    + ex.getMessage()
            );
            return;
        }

        for (Map<String, AttributeValue> event : events) {

            String eventId = event.get("eventId").s();
            String payload = event.get("payload").s();

            try {

                kafkaProducer.publish(eventId, payload)
                    .get(35, TimeUnit.SECONDS);

                repository.markPublished(eventId);

                System.out.println(
                    "Published event: " + eventId
                );

            } catch (Exception ex) {

                System.err.println(
                    "Publishing failed for event "
                    + eventId + ": " + ex.getMessage()
                );

                // Keep the event pending;
                // retry during the next scheduled cycle.
                break;
            }
        }
    }
}