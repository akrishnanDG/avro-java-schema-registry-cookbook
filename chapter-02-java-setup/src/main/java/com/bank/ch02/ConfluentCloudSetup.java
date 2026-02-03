package com.bank.ch02;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Demonstrates how to configure Kafka clients for Confluent Cloud.
 * 
 * <h2>Required Environment Variables</h2>
 * <pre>
 * CONFLUENT_CLOUD_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
 * CONFLUENT_CLOUD_API_KEY=your-kafka-api-key
 * CONFLUENT_CLOUD_API_SECRET=your-kafka-api-secret
 * CONFLUENT_CLOUD_SR_URL=https://psrc-xxxxx.us-east-1.aws.confluent.cloud
 * CONFLUENT_CLOUD_SR_API_KEY=your-sr-api-key
 * CONFLUENT_CLOUD_SR_API_SECRET=your-sr-api-secret
 * </pre>
 */
public class ConfluentCloudSetup {

    private static final Logger log = LoggerFactory.getLogger(ConfluentCloudSetup.class);

    // Configuration loaded from environment
    private final String bootstrapServers;
    private final String kafkaApiKey;
    private final String kafkaApiSecret;
    private final String schemaRegistryUrl;
    private final String srApiKey;
    private final String srApiSecret;

    public ConfluentCloudSetup() {
        this.bootstrapServers = requireEnv("CONFLUENT_CLOUD_BOOTSTRAP_SERVERS");
        this.kafkaApiKey = requireEnv("CONFLUENT_CLOUD_API_KEY");
        this.kafkaApiSecret = requireEnv("CONFLUENT_CLOUD_API_SECRET");
        this.schemaRegistryUrl = requireEnv("CONFLUENT_CLOUD_SR_URL");
        this.srApiKey = requireEnv("CONFLUENT_CLOUD_SR_API_KEY");
        this.srApiSecret = requireEnv("CONFLUENT_CLOUD_SR_API_SECRET");
    }

    /**
     * Creates a producer configured for Confluent Cloud with Avro serialization.
     */
    public <V> KafkaProducer<String, V> createProducer() {
        Properties props = new Properties();
        
        // =========================================
        // Kafka Cluster Connection (Confluent Cloud)
        // =========================================
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // SASL/PLAIN authentication for Confluent Cloud
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG,
            String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                "username=\"%s\" password=\"%s\";",
                kafkaApiKey, kafkaApiSecret
            )
        );
        
        // =========================================
        // Serialization
        // =========================================
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        
        // =========================================
        // Producer Reliability Settings
        // =========================================
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // =========================================
        // Schema Registry Configuration (Confluent Cloud)
        // =========================================
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // Basic auth for Schema Registry
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info", srApiKey + ":" + srApiSecret);
        
        // CRITICAL: Production settings
        props.put("auto.register.schemas", false);  // Register via CI/CD only
        
        // Subject naming strategy
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        props.put("key.subject.name.strategy", TopicNameStrategy.class.getName());
        
        return new KafkaProducer<>(props);
    }

    /**
     * Creates a consumer configured for Confluent Cloud with Avro deserialization.
     */
    public <V> KafkaConsumer<String, V> createConsumer(String groupId) {
        Properties props = new Properties();
        
        // =========================================
        // Kafka Cluster Connection (Confluent Cloud)
        // =========================================
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // SASL/PLAIN authentication
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG,
            String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                "username=\"%s\" password=\"%s\";",
                kafkaApiKey, kafkaApiSecret
            )
        );
        
        // =========================================
        // Deserialization
        // =========================================
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        
        // =========================================
        // Consumer Settings
        // =========================================
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);  // Manual commit
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        
        // =========================================
        // Schema Registry Configuration
        // =========================================
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info", srApiKey + ":" + srApiSecret);
        
        // Use generated Avro classes (SpecificRecord)
        props.put("specific.avro.reader", true);
        
        return new KafkaConsumer<>(props);
    }

    /**
     * Prints the configuration summary (with secrets masked).
     */
    public void printConfigSummary() {
        log.info("=== Confluent Cloud Configuration ===");
        log.info("Bootstrap Servers: {}", bootstrapServers);
        log.info("Kafka API Key: {}...", kafkaApiKey.substring(0, Math.min(8, kafkaApiKey.length())));
        log.info("Schema Registry URL: {}", schemaRegistryUrl);
        log.info("SR API Key: {}...", srApiKey.substring(0, Math.min(8, srApiKey.length())));
        log.info("");
        log.info("Security: SASL_SSL with PLAIN mechanism");
        log.info("auto.register.schemas: false (CI/CD registration)");
        log.info("specific.avro.reader: true (type-safe)");
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Required environment variable not set: " + name);
        }
        return value;
    }

    public static void main(String[] args) {
        try {
            ConfluentCloudSetup setup = new ConfluentCloudSetup();
            setup.printConfigSummary();
            
            // Create clients (will fail without proper credentials)
            // KafkaProducer<String, Account> producer = setup.createProducer();
            // KafkaConsumer<String, Account> consumer = setup.createConsumer("my-consumer-group");
            
        } catch (IllegalStateException e) {
            log.error("Configuration error: {}", e.getMessage());
            log.info("");
            log.info("Set the following environment variables:");
            log.info("  export CONFLUENT_CLOUD_BOOTSTRAP_SERVERS=pkc-xxxxx.region.provider.confluent.cloud:9092");
            log.info("  export CONFLUENT_CLOUD_API_KEY=your-kafka-api-key");
            log.info("  export CONFLUENT_CLOUD_API_SECRET=your-kafka-api-secret");
            log.info("  export CONFLUENT_CLOUD_SR_URL=https://psrc-xxxxx.region.provider.confluent.cloud");
            log.info("  export CONFLUENT_CLOUD_SR_API_KEY=your-sr-api-key");
            log.info("  export CONFLUENT_CLOUD_SR_API_SECRET=your-sr-api-secret");
        }
    }
}
