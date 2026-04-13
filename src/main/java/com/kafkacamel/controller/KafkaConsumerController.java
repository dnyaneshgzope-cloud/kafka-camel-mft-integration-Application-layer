package com.kafkacamel.controller;

import lombok.extern.slf4j.Slf4j;
import org.apache.camel.CamelContext;
import org.apache.camel.Route;
import org.apache.camel.ServiceStatus;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/kafka")
@Slf4j
public class KafkaConsumerController {

    private static final String CONSUMER_ROUTE_ID = "middleware-kafka-consumer";
    private static final String DLQ_ROUTE_ID      = "middleware-kafka-dlq-consumer";

    private final CamelContext camelContext;

    @Value("${kafka.brokers:localhost:9092}")
    private String brokers;

    @Value("${kafka.topic:messages-topic}")
    private String topic;

    @Value("${kafka.dlq-topic:messages-topic-dlq}")
    private String dlqTopic;

    @Value("${kafka.consumer-group:kafka-camel-group}")
    private String consumerGroup;

    public KafkaConsumerController(CamelContext camelContext) {
        this.camelContext = camelContext;
    }

    @GetMapping("/consumer/status")
    public ResponseEntity<Map<String, Object>> consumerStatus() {
        try {
            Map<String, String> routes = new LinkedHashMap<>();
            routes.put(CONSUMER_ROUTE_ID, routeStatus(CONSUMER_ROUTE_ID));
            routes.put(DLQ_ROUTE_ID,      routeStatus(DLQ_ROUTE_ID));

            return ResponseEntity.ok(Map.of(
                "status", "success",
                "routes", routes
            ));
        } catch (Exception e) {
            log.error("Error fetching consumer route status", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @PostMapping("/consumer/pause")
    public ResponseEntity<Map<String, Object>> pauseConsumer() {
        try {
            Route route = camelContext.getRoute(CONSUMER_ROUTE_ID);
            if (route == null) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("status", "error", "message", "Route not found: " + CONSUMER_ROUTE_ID));
            }
            camelContext.getRouteController().suspendRoute(CONSUMER_ROUTE_ID);
            log.info("Kafka consumer route suspended via REST");
            return ResponseEntity.ok(Map.of(
                "status", "paused",
                "route", CONSUMER_ROUTE_ID,
                "routeStatus", routeStatus(CONSUMER_ROUTE_ID)
            ));
        } catch (Exception e) {
            log.error("Error pausing consumer route", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @PostMapping("/consumer/resume")
    public ResponseEntity<Map<String, Object>> resumeConsumer() {
        try {
            Route route = camelContext.getRoute(CONSUMER_ROUTE_ID);
            if (route == null) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("status", "error", "message", "Route not found: " + CONSUMER_ROUTE_ID));
            }
            camelContext.getRouteController().resumeRoute(CONSUMER_ROUTE_ID);
            log.info("Kafka consumer route resumed via REST");
            return ResponseEntity.ok(Map.of(
                "status", "resumed",
                "route", CONSUMER_ROUTE_ID,
                "routeStatus", routeStatus(CONSUMER_ROUTE_ID)
            ));
        } catch (Exception e) {
            log.error("Error resuming consumer route", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/topics")
    public ResponseEntity<Map<String, Object>> listTopics() {
        try (AdminClient admin = buildAdminClient()) {
            ListTopicsResult listResult = admin.listTopics(
                    new ListTopicsOptions().listInternal(false));
            Set<String> names = listResult.names().get(10, TimeUnit.SECONDS);

            DescribeTopicsResult describeResult = admin.describeTopics(names);
            Map<String, TopicDescription> descriptions = describeResult.allTopicNames()
                    .get(10, TimeUnit.SECONDS);

            List<Map<String, Object>> topics = descriptions.values().stream()
                    .sorted(Comparator.comparing(TopicDescription::name))
                    .map(td -> {
                        Map<String, Object> t = new LinkedHashMap<>();
                        t.put("name", td.name());
                        t.put("partitions", td.partitions().size());
                        t.put("replicationFactor",
                                td.partitions().isEmpty() ? 0
                                        : td.partitions().get(0).replicas().size());
                        return t;
                    })
                    .toList();

            return ResponseEntity.ok(Map.of(
                "status",  "success",
                "broker",  brokers,
                "count",   topics.size(),
                "topics",  topics
            ));
        } catch (Exception e) {
            log.error("Error listing Kafka topics", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/topics/{topicName}")
    public ResponseEntity<Map<String, Object>> describeTopic(@PathVariable String topicName) {
        try (AdminClient admin = buildAdminClient()) {
            DescribeTopicsResult result = admin.describeTopics(List.of(topicName));
            TopicDescription desc = result.allTopicNames()
                    .get(10, TimeUnit.SECONDS)
                    .get(topicName);

            if (desc == null) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(Map.of("status", "not_found", "topic", topicName));
            }

            List<Map<String, Object>> partitions = desc.partitions().stream()
                    .map(pi -> {
                        Map<String, Object> p = new LinkedHashMap<>();
                        p.put("partition", pi.partition());
                        p.put("leader",    pi.leader() == null ? -1 : pi.leader().id());
                        p.put("replicas",  pi.replicas().stream()
                                .map(n -> n.id()).toList());
                        p.put("isr",       pi.isr().stream()
                                .map(n -> n.id()).toList());
                        return p;
                    })
                    .toList();

            return ResponseEntity.ok(Map.of(
                "status",     "success",
                "topic",      topicName,
                "partitions", partitions
            ));
        } catch (Exception e) {
            log.error("Error describing topic: {}", topicName, e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @GetMapping("/consumer/lag")
    public ResponseEntity<Map<String, Object>> consumerLag() {
        try (AdminClient admin = buildAdminClient()) {

            Map<TopicPartition, OffsetAndMetadata> committed = admin
                    .listConsumerGroupOffsets(consumerGroup)
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS)
                    .entrySet().stream()
                    .filter(e -> e.getKey().topic().equals(topic))
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

            if (committed.isEmpty()) {
                return ResponseEntity.ok(Map.of(
                    "status",        "success",
                    "consumerGroup", consumerGroup,
                    "topic",         topic,
                    "totalLag",      0,
                    "partitions",    List.of(),
                    "note",          "No committed offsets found — consumer may not have started yet"
                ));
            }

            Map<TopicPartition, Long> endOffsets = admin
                    .listOffsets(committed.keySet().stream()
                            .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest())))
                    .all()
                    .get(10, TimeUnit.SECONDS)
                    .entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));

            List<Map<String, Object>> partitions = committed.keySet().stream()
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .map(tp -> {
                        long end       = endOffsets.getOrDefault(tp, 0L);
                        long commitOff = committed.get(tp).offset();
                        long lag       = Math.max(0L, end - commitOff);
                        Map<String, Object> p = new LinkedHashMap<>();
                        p.put("partition",       tp.partition());
                        p.put("endOffset",       end);
                        p.put("committedOffset", commitOff);
                        p.put("lag",             lag);
                        return p;
                    })
                    .toList();

            long totalLag = partitions.stream()
                    .mapToLong(p -> (Long) p.get("lag"))
                    .sum();

            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status",        "success");
            body.put("consumerGroup", consumerGroup);
            body.put("topic",         topic);
            body.put("totalLag",      totalLag);
            body.put("partitions",    partitions);
            return ResponseEntity.ok(body);

        } catch (Exception e) {
            log.error("Error fetching consumer lag", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    private String routeStatus(String routeId) {
        ServiceStatus status = camelContext.getRouteController().getRouteStatus(routeId);
        return status == null ? "Unknown" : status.name();
    }

    private AdminClient buildAdminClient() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        return AdminClient.create(props);
    }
}
