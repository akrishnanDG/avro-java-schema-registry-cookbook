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
 * ANTI-PATTERN: Producer that sends JSON without any schema governance.
 * 
 * This represents the "v1" producer that sends account data with just accountId and balance.
 * When this producer is upgraded to v2 (adding fraudScore), consumers WILL BREAK.
 * 
 * <p>This class demonstrates what NOT to do in production Kafka systems.</p>
 */
public class NoSchemaProducerV1 {

    private static final Logger log = LoggerFactory.getLogger(NoSchemaProducerV1.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final KafkaProducer<String, String> producer;
    private final String topic;

    public NoSchemaProducerV1(String bootstrapServers, String topic) {
        this.topic = topic;
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Sends a v1 account message (accountId + balance only).
     */
    public void sendAccount(String accountId, long balance) {
        try {
            // Create JSON directly - NO SCHEMA!
            Map<String, Object> accountData = Map.of(
                "accountId", accountId,
                "balance", balance
            );
            
            String json = objectMapper.writeValueAsString(accountData);
            
            producer.send(new ProducerRecord<>(topic, accountId, json), (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send message", exception);
                } else {
                    log.info("Sent v1 account: {}", json);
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
     * Demo: Run this to produce v1 messages.
     * Then run NoSchemaProducerV2 to see what happens when schema changes.
     */
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String topic = "account-events-no-schema";

        NoSchemaProducerV1 producer = new NoSchemaProducerV1(bootstrapServers, topic);
        
        try {
            // Send some v1 messages
            producer.sendAccount("ACC001", 10000L);
            producer.sendAccount("ACC002", 25000L);
            producer.sendAccount("ACC003", 5000L);
            
            log.info("Produced 3 v1 account messages");
            Thread.sleep(1000); // Allow async sends to complete
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            producer.close();
        }
    }
}
