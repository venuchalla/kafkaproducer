package com.venu.kafkaproducer.service;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

@Service
public class KafkaAvailabilityService {

    private final KafkaAdmin kafkaAdmin;
    private final String topic;

    private volatile boolean available = false;
    private volatile String status = "STARTING";

    public KafkaAvailabilityService(
            KafkaAdmin kafkaAdmin,
            @Value("${app.kafka.topic}") String topic) {

        this.kafkaAdmin = kafkaAdmin;
        this.topic = topic;
    }

    public synchronized boolean checkAvailability() {

        try (AdminClient admin = AdminClient.create(
                kafkaAdmin.getConfigurationProperties())) {

            admin.describeCluster()
                    .nodes()
                    .get(5, TimeUnit.SECONDS);

            TopicDescription description = admin
                    .describeTopics(List.of(topic))
                    .allTopicNames()
                    .get(5, TimeUnit.SECONDS)
                    .get(topic);

            boolean healthy = description.partitions()
                    .stream()
                    .allMatch(p -> p.leader() != null);

            if (!healthy) {
                setUnavailable("TOPIC_UNAVAILABLE");
                return false;
            }

            if (!available) {
                System.out.println(
                    "RECOVERY: Kafka publisher enabled"
                );
            }

            available = true;
            status = "ACTIVE";

            return true;

        } catch (Exception ex) {

            setUnavailable("KAFKA_OR_TOPIC_UNAVAILABLE");

            return false;
        }
    }

    private void setUnavailable(String reason) {

        if (available || !reason.equals(status)) {
            System.err.println(
                "ALERT: Kafka publisher paused: " + reason
            );
        }

        available = false;
        status = reason;
    }

    public boolean isAvailable() {
        return available;
    }

    public String getStatus() {
        return status;
    }
}