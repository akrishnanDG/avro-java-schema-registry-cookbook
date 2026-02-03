package com.bank.ch01.withschema;

import com.bank.ch01.AccountV1;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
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
 * CORRECT APPROACH: Consumer that uses Avro with Schema Registry.
 * 
 * <p>How it works:</p>
 * <ol>
 *   <li>Consumer receives message with 4-byte schema ID prefix</li>
 *   <li>Deserializer extracts schema ID from the prefix</li>
 *   <li>Schema is fetched from Schema Registry (and cached)</li>
 *   <li>Message is deserialized using the correct schema version</li>
 * </ol>
 * 
 * <p>This approach prevents all three failure modes:</p>
 * <ul>
 *   <li>No deserialization exceptions - schema is always available</li>
 *   <li>No silent data loss - schema defines all fields</li>
 *   <li>No type confusion - binary format uses field positions from schema</li>
 * </ul>
 */
public class AvroSchemaConsumer {

    private static final Logger log = LoggerFactory.getLogger(AvroSchemaConsumer.class);

    private final KafkaConsumer<String, AccountV1> consumer;
    private volatile boolean running = true;

    public AvroSchemaConsumer(String bootstrapServers, String schemaRegistryUrl, 
                               String groupId, String topic) {
        
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // IMPORTANT: Use specific.avro.reader=true for type-safe deserialization
        props.put("specific.avro.reader", true);
        
        this.consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
    }

    /**
     * Consumes messages with type-safe Avro deserialization.
     */
    public void consume() {
        log.info("Starting Avro consumer with Schema Registry...");
        
        while (running) {
            ConsumerRecords<String, AccountV1> records = consumer.poll(Duration.ofMillis(1000));
            
            for (ConsumerRecord<String, AccountV1> record : records) {
                processMessage(record.value());
            }
            
            if (!records.isEmpty()) {
                consumer.commitSync();
            }
        }
    }

    private void processMessage(AccountV1 account) {
        // Type-safe access to fields - compiler catches errors!
        String accountId = account.getAccountId();
        long balance = account.getBalance();
        
        log.info("Processed account: id={}, balance={} cents", accountId, balance);
        
        // Business logic with type safety
        if (balance < 0) {
            log.warn("Account {} has negative balance!", accountId);
        }
    }

    public void stop() {
        running = false;
    }

    public void close() {
        consumer.close();
    }

    /**
     * Demo: Run this consumer with the Avro producer.
     */
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String schemaRegistryUrl = "http://localhost:8081";
        String topic = "account-events";
        String groupId = "avro-consumer-" + System.currentTimeMillis();

        AvroSchemaConsumer consumer = new AvroSchemaConsumer(
            bootstrapServers, schemaRegistryUrl, groupId, topic);
        
        // Add shutdown hook for graceful termination
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received");
            consumer.stop();
            consumer.close();
        }));
        
        try {
            consumer.consume();
        } finally {
            consumer.close();
        }
    }
}
