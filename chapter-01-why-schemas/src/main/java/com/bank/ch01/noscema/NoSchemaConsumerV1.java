package com.bank.ch01.noscema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * ANTI-PATTERN: Consumer that expects a specific JSON structure without schema governance.
 * 
 * This consumer expects: {"accountId": "...", "balance": 12345}
 * 
 * <p>Problems this consumer will face:</p>
 * <ul>
 *   <li>When v2 producer adds "fraudScore", this consumer ignores it (silent data loss)</li>
 *   <li>If a producer removes "balance", this consumer crashes with NPE</li>
 *   <li>If types change (balance: "12345" vs balance: 12345), parsing fails</li>
 *   <li>No way to know if the message format changed</li>
 * </ul>
 */
public class NoSchemaConsumerV1 {

    private static final Logger log = LoggerFactory.getLogger(NoSchemaConsumerV1.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final KafkaConsumer<String, String> consumer;

    public NoSchemaConsumerV1(String bootstrapServers, String groupId, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
    }

    /**
     * Consumes messages expecting v1 format.
     * When v2 messages arrive with extra fields, data is silently lost.
     */
    public void consume() {
        log.info("Starting consumer (expecting v1 format: accountId + balance only)...");
        
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            
            for (ConsumerRecord<String, String> record : records) {
                try {
                    processMessage(record.value());
                } catch (Exception e) {
                    log.error("FAILURE! Could not process message: {}", record.value(), e);
                    // In production, this could crash the entire consumer or cause data loss
                }
            }
        }
    }

    private void processMessage(String json) throws Exception {
        JsonNode node = objectMapper.readTree(json);
        
        // Extract expected v1 fields
        String accountId = node.get("accountId").asText();
        long balance = node.get("balance").asLong();
        
        // PROBLEM 1: This consumer silently ignores any extra fields (like fraudScore)
        // The business logic never sees the fraud score, potentially missing fraud alerts!
        if (node.has("fraudScore")) {
            log.warn("SILENT DATA LOSS: Received fraudScore={} but this consumer ignores it!",
                node.get("fraudScore").asInt());
        }
        
        log.info("Processed account: id={}, balance={} cents", accountId, balance);
        
        // Business logic that only knows about v1 fields
        if (balance < 0) {
            log.warn("Account {} has negative balance!", accountId);
        }
    }

    public void close() {
        consumer.close();
    }

    /**
     * Demo: Run this consumer while producers send v1 and v2 messages.
     * Watch how it silently loses the fraudScore data from v2 messages.
     */
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String topic = "account-events-no-schema";
        String groupId = "no-schema-consumer-v1-" + System.currentTimeMillis();

        NoSchemaConsumerV1 consumer = new NoSchemaConsumerV1(bootstrapServers, groupId, topic);
        
        try {
            consumer.consume();
        } finally {
            consumer.close();
        }
    }
}
