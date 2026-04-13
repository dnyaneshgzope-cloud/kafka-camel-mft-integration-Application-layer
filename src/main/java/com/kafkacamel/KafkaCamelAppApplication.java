package com.kafkacamel;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Application Layer entry point.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Exposes REST API for sending messages, querying the database, MFT uploads,
 *       and Kafka consumer/topic management.</li>
 *   <li>Contains the Kafka producer route ({@code direct:sendMessage → Kafka}).</li>
 *   <li>Owns JPA entities, repositories, and shared infrastructure services
 *       (DatabaseService, GcsStorageService, SecretManagerService, KmsCryptoService).</li>
 * </ul>
 *
 * <p>The <b>middleware layer</b> (file ingestion, Kafka consumer processing,
 * ServiceNow, GitLab) lives in the separate {@code kafka-camel-middleware-layer}
 * repository and communicates with this service exclusively via Kafka topics.
 */
@SpringBootApplication
public class KafkaCamelAppApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaCamelAppApplication.class, args);
    }
}

