package com.bank.common.serdes;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Production-ready factory for creating Kafka SerDes, Producers, and Consumers
 * configured for use with Confluent Schema Registry.
 * 
 * <p>Key production principles enforced by this factory:</p>
 * <ul>
 *   <li>{@code auto.register.schemas=false} - Schemas must be pre-registered via CI/CD</li>
 *   <li>{@code specific.avro.reader=true} - Type-safe deserialization</li>
 *   <li>{@code use.latest.version=true} - Avro projects old data into latest schema (requires BACKWARD compatibility)</li>
 *   <li>TopicNameStrategy - Predictable subject naming</li>
 * </ul>
 * 
 * @see <a href="https://docs.confluent.io/platform/current/schema-registry/sr-client-configs.html">
 *      Schema Registry Client Configuration</a>
 */
public final class BankingSerDesFactory {

    private BankingSerDesFactory() {
        // Utility class - no instantiation
    }

    // =========================================================================
    // SerDes Creation
    // =========================================================================

    /**
     * Creates a type-safe Avro Serde for any generated Avro class.
     * Configured for production use with auto-registration disabled.
     *
     * @param schemaRegistryUrl Schema Registry URL (e.g., "http://localhost:8081")
     * @param authConfig        Authentication configuration (can be empty for local dev)
     * @param isKey             true if this Serde is for message keys, false for values
     * @param <T>               Type of the Avro record
     * @return Configured Serde instance
     */
    public static <T extends SpecificRecord> Serde<T> createAvroSerde(
            String schemaRegistryUrl,
            Map<String, String> authConfig,
            boolean isKey) {
        
        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", schemaRegistryUrl);
        config.putAll(authConfig);
        
        // CRITICAL: Production configuration
        config.put("auto.register.schemas", false);
        config.put("specific.avro.reader", true);
        // use.latest.version=true with BACKWARD compatibility allows Avro to project
        // old data into the latest schema, so consumer code handles only ONE version
        config.put("use.latest.version", true);
        
        Serde<T> serde = new SpecificAvroSerde<>();
        serde.configure(config, isKey);
        return serde;
    }

    /**
     * Creates Serde for local development (no authentication required).
     */
    public static <T extends SpecificRecord> Serde<T> createAvroSerdeForLocalDev(
            String schemaRegistryUrl,
            boolean isKey) {
        return createAvroSerde(schemaRegistryUrl, Map.of(), isKey);
    }

    // =========================================================================
    // Producer Creation
    // =========================================================================

    /**
     * Creates a Kafka producer with Avro serialization configured for production.
     *
     * @param bootstrapServers  Kafka bootstrap servers
     * @param schemaRegistryUrl Schema Registry URL
     * @param authConfig        Schema Registry authentication
     * @param <V>               Value type (must extend SpecificRecord)
     * @return Configured KafkaProducer
     */
    public static <V extends SpecificRecord> KafkaProducer<String, V> createProducer(
            String bootstrapServers,
            String schemaRegistryUrl,
            Map<String, String> authConfig) {
        
        Properties props = new Properties();
        
        // Kafka connection
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // Producer reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("auto.register.schemas", false);  // NEVER in production
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        props.put("key.subject.name.strategy", TopicNameStrategy.class.getName());
        
        // Authentication
        props.putAll(authConfig);
        
        return new KafkaProducer<>(props);
    }

    /**
     * Creates a producer with custom key serializer.
     */
    public static <K, V extends SpecificRecord> KafkaProducer<K, V> createProducer(
            String bootstrapServers,
            String schemaRegistryUrl,
            Map<String, String> authConfig,
            Class<? extends Serializer<K>> keySerializerClass) {
        
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializerClass);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("auto.register.schemas", false);
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        props.putAll(authConfig);
        
        return new KafkaProducer<>(props);
    }

    /**
     * Creates a producer for local development (no authentication).
     */
    public static <V extends SpecificRecord> KafkaProducer<String, V> createProducerForLocalDev(
            String bootstrapServers,
            String schemaRegistryUrl) {
        return createProducer(bootstrapServers, schemaRegistryUrl, Map.of());
    }

    // =========================================================================
    // Consumer Creation
    // =========================================================================

    /**
     * Creates a Kafka consumer with Avro deserialization configured for production.
     *
     * @param bootstrapServers  Kafka bootstrap servers
     * @param schemaRegistryUrl Schema Registry URL
     * @param groupId           Consumer group ID
     * @param authConfig        Schema Registry authentication
     * @param <V>               Value type (must extend SpecificRecord)
     * @return Configured KafkaConsumer
     */
    public static <V extends SpecificRecord> KafkaConsumer<String, V> createConsumer(
            String bootstrapServers,
            String schemaRegistryUrl,
            String groupId,
            Map<String, String> authConfig) {
        
        Properties props = new Properties();
        
        // Kafka connection
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        
        // Consumer settings
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("specific.avro.reader", true);  // Type-safe deserialization
        
        // Authentication
        props.putAll(authConfig);
        
        return new KafkaConsumer<>(props);
    }

    /**
     * Creates a consumer with custom key deserializer.
     */
    public static <K, V extends SpecificRecord> KafkaConsumer<K, V> createConsumer(
            String bootstrapServers,
            String schemaRegistryUrl,
            String groupId,
            Map<String, String> authConfig,
            Class<? extends Deserializer<K>> keyDeserializerClass) {
        
        Properties props = new Properties();
        
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializerClass);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("specific.avro.reader", true);
        
        props.putAll(authConfig);
        
        return new KafkaConsumer<>(props);
    }

    /**
     * Creates a consumer for local development (no authentication).
     */
    public static <V extends SpecificRecord> KafkaConsumer<String, V> createConsumerForLocalDev(
            String bootstrapServers,
            String schemaRegistryUrl,
            String groupId) {
        return createConsumer(bootstrapServers, schemaRegistryUrl, groupId, Map.of());
    }
}
