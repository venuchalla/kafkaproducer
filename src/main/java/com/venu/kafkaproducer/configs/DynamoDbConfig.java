package com.venu.kafkaproducer.configs;

import java.net.URI;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder;

@Configuration
public class DynamoDbConfig {

    @Value("${app.dynamodb.endpoint:}")
    private String endpoint;

    @Value("${app.dynamodb.region}")
    private String region;

    @Bean
    public DynamoDbClient dynamoDbClient() {

        DynamoDbClientBuilder builder = DynamoDbClient.builder()
                .region(Region.of(region));

        if (!endpoint.isBlank()) {

            builder.endpointOverride(URI.create(endpoint));

            builder.credentialsProvider(
                StaticCredentialsProvider.create(
                    AwsBasicCredentials.create("dummy", "dummy")
                )
            );
        }

        return builder.build();
    }
}