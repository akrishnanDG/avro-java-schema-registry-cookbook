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

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String schemaRegistryUrl = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");
        String topic = "account-events";

        TopicNameStrategyDemo demo = new TopicNameStrategyDemo(bootstrapServers, schemaRegistryUrl, topic);
        
        try {
            demo.sendAccountCreatedEvent("ACC001", "John Doe", 10000L);
            demo.sendAccountCreatedEvent("ACC002", "Jane Smith", 25000L);
        } finally {
            demo.close();
        }
    }
}
