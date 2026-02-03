package com.bank.ch01.noscema;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Properties;

/**
 * ANTI-PATTERN: Producer v2 that adds a new field WITHOUT schema governance.
 * 
 * This producer adds "fraudScore" to the account data. This will cause problems:
 * 1. Old consumers expecting only {accountId, balance} may fail
 * 2. If fields are reordered, consumers might read wrong values
 * 3. No compatibility check - producer just starts sending new format
 * 
 * <p>In a real scenario, this causes RUNTIME FAILURES in production.</p>
 */
public class NoSchemaProducerV2 {

    private static final Logger log = LoggerFactory.getLogger(NoSchemaProducerV2.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final KafkaProducer<String, String> producer;
    private final String topic;

    public NoSchemaProducerV2(String bootstrapServers, String topic) {
        this.topic = topic;
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Sends a v2 account message (accountId + balance + fraudScore).
     * The new field "fraudScore" is added WITHOUT any coordination with consumers.
     */
    public void sendAccount(String accountId, long balance, int fraudScore) {
        try {
            // Create JSON with NEW FIELD - breaks consumers!
            Map<String, Object> accountData = Map.of(
                "accountId", accountId,
                "balance", balance,
                "fraudScore", fraudScore  // NEW FIELD - no schema governance!
            );
            
            String json = objectMapper.writeValueAsString(accountData);
            
            producer.send(new ProducerRecord<>(topic, accountId, json), (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send message", exception);
                } else {
                    log.info("Sent v2 account: {}", json);
                }
            });
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize account", e);
        }
    }

    public void close() {
        producer.close();
    }

    /**
     * Demo: Run this AFTER NoSchemaProducerV1 to produce v2 messages.
     * Then watch NoSchemaConsumerV1 struggle with mixed messages.
     */
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String topic = "account-events-no-schema";

        NoSchemaProducerV2 producer = new NoSchemaProducerV2(bootstrapServers, topic);
        
        try {
            // Send some v2 messages (with fraudScore)
            producer.sendAccount("ACC004", 15000L, 25);
            producer.sendAccount("ACC005", 50000L, 75);  // High fraud score
            producer.sendAccount("ACC006", 8000L, 10);
            
            log.info("Produced 3 v2 account messages (with fraudScore)");
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            producer.close();
        }
    }
}
