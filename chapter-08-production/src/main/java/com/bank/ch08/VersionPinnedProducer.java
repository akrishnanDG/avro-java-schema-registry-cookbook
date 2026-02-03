package com.bank.ch08;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.Future;

/**
 * Producer that pins to a specific schema version for deterministic behavior.
 * 
 * <p>Uses the `use.schema.id` configuration to ensure all messages use
 * exactly the specified schema version, regardless of what's "latest"
 * in Schema Registry.</p>
 * 
 * <h2>When to Use</h2>
 * <ul>
 *   <li>Zero-downtime deployments with schema changes</li>
 *   <li>A/B testing with different schema versions</li>
 *   <li>Gradual rollout of schema changes</li>
 *   <li>Guaranteed consistency during blue-green deployments</li>
 * </ul>
 * 
 * <h2>How It Works</h2>
 * <pre>
 * Normal producer:
 *   - Looks up "latest" schema for subject
 *   - Schema ID can change between deployments
 *   - Potential for mixed versions during rollout
 * 
 * Version-pinned producer:
 *   - Uses explicit schema ID (e.g., 42)
 *   - Same ID used regardless of SR state
 *   - Consistent serialization across all instances
 * </pre>
 *
 * @param <V> Value type (SpecificRecord)
 */
public class VersionPinnedProducer<V extends SpecificRecord> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VersionPinnedProducer.class);

    private final KafkaProducer<String, V> producer;
    private final int pinnedSchemaId;
    private final String topic;

    /**
     * Creates a version-pinned producer.
     *
     * @param bootstrapServers  Kafka bootstrap servers
     * @param schemaRegistryUrl Schema Registry URL
     * @param topic             Target topic
     * @param pinnedSchemaId    The exact schema ID to use
     */
    public VersionPinnedProducer(
            String bootstrapServers,
            String schemaRegistryUrl,
            String topic,
            int pinnedSchemaId) {
        
        this.topic = topic;
        this.pinnedSchemaId = pinnedSchemaId;
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("auto.register.schemas", false);
        
        // THE KEY CONFIGURATION: Pin to specific schema ID
        props.put("use.schema.id", pinnedSchemaId);
        
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        this.producer = new KafkaProducer<>(props);
        
        log.info("Created version-pinned producer:");
        log.info("  Topic: {}", topic);
        log.info("  Pinned Schema ID: {}", pinnedSchemaId);
    }

    /**
     * Sends a message using the pinned schema version.
     */
    public Future<RecordMetadata> send(String key, V value) {
        return producer.send(new ProducerRecord<>(topic, key, value), (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send with schema ID {}", pinnedSchemaId, exception);
            } else {
                log.debug("Sent message with pinned schema ID {} to {}:{}:{}", 
                    pinnedSchemaId, metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }

    /**
     * Demonstrates version pinning for blue-green deployment.
     */
    public static void demonstrateBlueGreenDeployment() {
        log.info("=== Version Pinning for Blue-Green Deployment ===");
        log.info("");
        log.info("Scenario: Deploying new schema (v2) while keeping old (v1) running");
        log.info("");
        log.info("Step 1: Register new schema v2 (ID: 43) via CI/CD");
        log.info("        Old schema v1 (ID: 42) still in use");
        log.info("");
        log.info("Step 2: Deploy 'green' producer instances pinned to ID 43");
        log.info("        props.put(\"use.schema.id\", 43);");
        log.info("");
        log.info("Step 3: 'Blue' producer instances still use ID 42");
        log.info("        Traffic splits between blue and green");
        log.info("");
        log.info("Step 4: Verify green instances working correctly");
        log.info("        Monitor for errors, latency, etc.");
        log.info("");
        log.info("Step 5: Shift all traffic to green (ID 43)");
        log.info("        Retire blue instances");
        log.info("");
        log.info("Benefit: Zero-downtime, instant rollback by reverting to ID 42");
    }

    public static void main(String[] args) {
        demonstrateBlueGreenDeployment();
    }
}
