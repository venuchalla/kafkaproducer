package com.venu.kafkaproducer.repository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Repository;

import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

@Repository
public class DynamoDbTestRepository {

    private final DynamoDbClient dynamoDbClient;
    private final String tableName;

    public DynamoDbTestRepository(
            DynamoDbClient dynamoDbClient,
            @Value("${app.dynamodb.table-name}") String tableName) {

        this.dynamoDbClient = dynamoDbClient;
        this.tableName = tableName;
    }

    public void save(String source ,String eventId, String eventType, String payload) {
        Map<String, AttributeValue> item = Map.of(
                "eventId", AttributeValue.fromS(eventId),
                "eventType", AttributeValue.fromS(eventType),
                "source", AttributeValue.fromS(source),
                "payload", AttributeValue.fromS(payload),
                "status", AttributeValue.fromS("PENDING"),
                "retryCount", AttributeValue.fromN("0"),
                "receivedAt", AttributeValue.fromS(
                        Instant.now().toString())
        );

        PutItemRequest request = PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression("attribute_not_exists(eventId)")
                .build();

        dynamoDbClient.putItem(request);
    }

    public Map<String, AttributeValue> findById(String eventId) {

        GetItemRequest request = GetItemRequest.builder()
                .tableName(tableName)
                .key(Map.of(
                        "eventId", AttributeValue.fromS(eventId)
                ))
                .build();

        return dynamoDbClient.getItem(request).item();
    }

    public void markPublished(String eventId) {

        dynamoDbClient.updateItem(
                UpdateItemRequest.builder()
                        .tableName(tableName)
                        .key(Map.of(
                                "eventId",
                                AttributeValue.fromS(eventId)
                        ))
                        .updateExpression(
                                "SET #status = :published, publishedAt = :time"
                        )
                        .conditionExpression("#status = :pending")
                        .expressionAttributeNames(
                                Map.of("#status", "status")
                        )
                        .expressionAttributeValues(
                                Map.of(
                                        ":published",
                                        AttributeValue.fromS("PUBLISHED"),

                                        ":pending",
                                        AttributeValue.fromS("PENDING"),

                                        ":time",
                                        AttributeValue.fromS(
                                                Instant.now().toString()
                                        )
                                )
                        )
                        .build()
        );
    }
    public void markPublishedOne(String eventId) {

        dynamoDbClient.updateItem(
                UpdateItemRequest.builder()
                        .tableName(tableName)
                        .key(Map.of(
                                "eventId",
                                AttributeValue.fromS(eventId)
                        ))
                        .updateExpression(
                                "SET #status = :published, publishedAt = :time"
                        )
                        .conditionExpression("#status = :pending")
                        .expressionAttributeNames(
                                Map.of("#status", "status")
                        )
                        .expressionAttributeValues(
                                Map.of(
                                        ":published",
                                        AttributeValue.fromS("PUBLISHED"),

                                        ":pending",
                                        AttributeValue.fromS("PENDING"),

                                        ":time",
                                        AttributeValue.fromS(
                                                Instant.now().toString()
                                        )
                                )
                        )
                        .build()
        );
    }
    public List<Map<String, AttributeValue>> findPendingtwo(int batchSize) {

        List<Map<String, AttributeValue>> pending =
                new ArrayList<>();

        Map<String, AttributeValue> startKey = null;

        do {
            ScanRequest request = ScanRequest.builder()
                    .tableName(tableName)
                    .filterExpression("#status = :pending")
                    .expressionAttributeNames(
                            Map.of("#status", "status")
                    )
                    .expressionAttributeValues(
                            Map.of(
                                    ":pending",
                                    AttributeValue.fromS("PENDING")
                            )
                    )
                    .limit(batchSize)
                    .exclusiveStartKey(
                            startKey == null ? Map.of() : startKey
                    )
                    .build();

            ScanResponse response = dynamoDbClient.scan(request);

            for (Map<String, AttributeValue> item : response.items()) {
                pending.add(item);

                if (pending.size() >= batchSize) {
                    return pending;
                }
            }

            startKey = response.lastEvaluatedKey();

        } while (startKey != null && !startKey.isEmpty());

        return pending;
    }

    public List<Map<String, AttributeValue>> findPending(int batchSize) {

        List<Map<String, AttributeValue>> pending = new ArrayList<>();

        Map<String, AttributeValue> lastEvaluatedKey = null;

        do {

            ScanRequest.Builder requestBuilder = ScanRequest.builder()
                    .tableName(tableName)
                    .filterExpression("#status = :pending")
                    .expressionAttributeNames(
                            Map.of("#status", "status")
                    )
                    .expressionAttributeValues(
                            Map.of(
                                    ":pending",
                                    AttributeValue.fromS("PENDING")
                            )
                    )
                    .limit(batchSize);

            // Only include pagination key when DynamoDB returns one.
            if (lastEvaluatedKey != null
                    && !lastEvaluatedKey.isEmpty()) {

                requestBuilder.exclusiveStartKey(lastEvaluatedKey);
            }

            ScanResponse response =
                    dynamoDbClient.scan(requestBuilder.build());

            pending.addAll(response.items());

            if (pending.size() >= batchSize) {
                return pending.subList(0, batchSize);
            }

            lastEvaluatedKey = response.lastEvaluatedKey();

        } while (lastEvaluatedKey != null
                && !lastEvaluatedKey.isEmpty());

        return pending;
    }
}