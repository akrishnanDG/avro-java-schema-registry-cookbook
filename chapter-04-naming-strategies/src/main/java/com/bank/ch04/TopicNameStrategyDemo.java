package com.bank.ch04;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

/**
 * Demonstrates the RECOMMENDED approach: TopicNameStrategy.
 * 
 * <h2>TopicNameStrategy Subject Naming</h2>
 * <pre>
 * Subject name = "{topic}-key" or "{topic}-value"
 * 
 * Example:
 *   Topic: account-events
 *   Key subject: account-events-key
 *   Value subject: account-events-value
 * </pre>
 * 
 * <h2>Why TopicNameStrategy is Superior</h2>
 * <ul>
 *   <li>PREDICTABLE: Subject name is derived from topic name</li>
 *   <li>DISCOVERABLE: Easy to find schema for a topic</li>
 *   <li>GOVERNABLE: Topic owners own the schema</li>
 *   <li>SIMPLE: No surprises with schema resolution</li>
 * </ul>
 */
public class TopicNameStrategyDemo {

    private static final Logger log = LoggerFactory.getLogger(TopicNameStrategyDemo.class);

    private final KafkaProducer<String, AccountCreatedEvent> producer;
    private final String topic;

    public TopicNameStrategyDemo(String bootstrapServers, String schemaRegistryUrl, String topic) {
        this.topic = topic;
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // PRODUCTION SETTINGS: Schema must be pre-registered via curl (see README.md)
        props.put("auto.register.schemas", false);  // NEVER true in production
        
        // THE KEY CONFIGURATION: TopicNameStrategy
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        props.put("key.subject.name.strategy", TopicNameStrategy.class.getName());
        
        this.producer = new KafkaProducer<>(props);
    }

    public void sendAccountCreatedEvent(String accountId, String ownerName, long initialBalance) {
        AccountCreatedEvent event = AccountCreatedEvent.newBuilder()
            .setEventId(UUID.randomUUID().toString())
            .setTimestamp(Instant.now())
            .setAccountId(accountId)
            .setOwnerName(ownerName)
            .setInitialBalance(initialBalance)
            .build();
        
        // With TopicNameStrategy:
        // - Value subject: account-events-value
        // - Key subject: account-events-key (if key was Avro)
        producer.send(new ProducerRecord<>(topic, accountId, event), (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send event", exception);
            } else {
                log.info("Sent AccountCreatedEvent to {}", topic);
                log.info("  Subject name: {}-value (TopicNameStrategy)", topic);
                log.info("  Event: accountId={}, owner={}", accountId, ownerName);
            }
        });
    }

    public void close() {
        producer.flush();
        producer.close();
    }

    /**
     * Explains why TopicNameStrategy is the recommended approach.
     */
    public static void explainTopicNameStrategy() {
        log.info("=== Why TopicNameStrategy is Recommended ===");
        log.info("");
        log.info("Subject naming: {topic}-key, {topic}-value");
        log.info("");
        log.info("BENEFITS:");
        log.info("  1. PREDICTABLE: Given topic 'payments', subject is 'payments-value'");
        log.info("  2. DISCOVERABLE: Easy to find schemas for a topic");
        log.info("  3. GOVERNABLE: Topic owners control the schema");
        log.info("  4. ONE-TO-ONE: Each topic has exactly one value schema");
        log.info("");
        log.info("COMPARED TO RecordNameStrategy:");
        log.info("  RecordNameStrategy: subject = record's full name (com.bank.ch04.AccountCreatedEvent)");
        log.info("  Problem: Same record type used on multiple topics shares ONE schema version");
        log.info("  Problem: Hard to discover which topics use which schemas");
        log.info("  Problem: Global schema evolution across all topics");
        log.info("");
        log.info("RECOMMENDATION: ALWAYS use TopicNameStrategy for production systems.");
    }

    public static void main(String[] args) {
        explainTopicNameStrategy();
        
        String bootstrapServers = "localhost:9092";
        String schemaRegistryUrl = "http://localhost:8081";
        String topic = "account-events";

        TopicNameStrategyDemo demo = new TopicNameStrategyDemo(
            bootstrapServers, schemaRegistryUrl, topic);
        
        try {
            demo.sendAccountCreatedEvent("ACC001", "John Doe", 10000L);
            demo.sendAccountCreatedEvent("ACC002", "Jane Smith", 25000L);
        } finally {
            demo.close();
        }
    }
}
