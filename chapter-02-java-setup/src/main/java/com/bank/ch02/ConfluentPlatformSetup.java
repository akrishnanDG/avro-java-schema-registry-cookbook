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
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Demonstrates how to configure Kafka clients for Confluent Platform (self-managed).
 * 
 * <p>Confluent Platform supports multiple authentication mechanisms:</p>
 * <ul>
 *   <li>PLAINTEXT - No authentication (development only)</li>
 *   <li>SSL/TLS - Certificate-based authentication</li>
 *   <li>SASL/PLAIN - Username/password authentication</li>
 *   <li>SASL/SCRAM - Salted Challenge Response Authentication</li>
 *   <li>SASL/GSSAPI - Kerberos authentication</li>
 *   <li>SASL/OAUTHBEARER - OAuth 2.0 / RBAC</li>
 * </ul>
 */
public class ConfluentPlatformSetup {

    private static final Logger log = LoggerFactory.getLogger(ConfluentPlatformSetup.class);

    private final String bootstrapServers;
    private final String schemaRegistryUrl;

    public ConfluentPlatformSetup(String bootstrapServers, String schemaRegistryUrl) {
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    // =========================================================================
    // PLAINTEXT (Development Only)
    // =========================================================================

    /**
     * Creates a producer for local development with no authentication.
     * NEVER use in production.
     */
    public <V> KafkaProducer<String, V> createProducerPlaintext() {
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Schema Registry - no auth for local dev
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("auto.register.schemas", false);
        props.put("use.latest.version", false);
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        return new KafkaProducer<>(props);
    }

    // =========================================================================
    // mTLS Authentication
    // =========================================================================

    /**
     * Creates a producer with mutual TLS (certificate-based) authentication.
     * This is common in enterprise deployments.
     */
    public <V> KafkaProducer<String, V> createProducerWithMTLS(
            String keystorePath,
            String keystorePassword,
            String truststorePath,
            String truststorePassword,
            String keyPassword) {
        
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // =========================================
        // SSL/TLS Configuration
        // =========================================
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        
        // Client certificate (for client authentication)
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystorePath);
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, keystorePassword);
        props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, keyPassword);
        
        // Trust store (to verify server certificate)
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword);
        
        // =========================================
        // Schema Registry with mTLS
        // =========================================
        props.put("schema.registry.url", schemaRegistryUrl.replace("http://", "https://"));
        props.put("schema.registry.ssl.keystore.location", keystorePath);
        props.put("schema.registry.ssl.keystore.password", keystorePassword);
        props.put("schema.registry.ssl.truststore.location", truststorePath);
        props.put("schema.registry.ssl.truststore.password", truststorePassword);
        
        props.put("auto.register.schemas", false);
        props.put("use.latest.version", false);
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        return new KafkaProducer<>(props);
    }

    // =========================================================================
    // SASL/SCRAM Authentication
    // =========================================================================

    /**
     * Creates a producer with SASL/SCRAM authentication over SSL.
     * Common in containerized and cloud deployments.
     */
    public <V> KafkaProducer<String, V> createProducerWithSASLScram(
            String username,
            String password,
            String truststorePath,
            String truststorePassword,
            String srUsername,
            String srPassword) {
        
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // =========================================
        // SASL/SCRAM over SSL
        // =========================================
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        props.put(SaslConfigs.SASL_JAAS_CONFIG,
            String.format(
                "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                "username=\"%s\" password=\"%s\";",
                username, password
            )
        );
        
        // Trust store for SSL
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword);
        
        // =========================================
        // Schema Registry with Basic Auth
        // =========================================
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("basic.auth.credentials.source", "USER_INFO");
        props.put("basic.auth.user.info", srUsername + ":" + srPassword);
        
        props.put("auto.register.schemas", false);
        props.put("use.latest.version", false);
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        return new KafkaProducer<>(props);
    }

    // =========================================================================
    // RBAC with OAuth Bearer Token
    // =========================================================================

    /**
     * Creates a producer with RBAC/OAuth authentication.
     * Used with Confluent Platform RBAC.
     */
    public <V> KafkaProducer<String, V> createProducerWithRBAC(
            String oauthToken,
            String truststorePath,
            String truststorePassword) {
        
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // =========================================
        // OAuth Bearer Token Authentication
        // =========================================
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "OAUTHBEARER");
        props.put(SaslConfigs.SASL_JAAS_CONFIG,
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required " +
            "unsecuredLoginStringClaim_sub=\"admin\";"  // Simplified for demo
        );
        
        // In production, use a proper token callback handler
        // props.put(SaslConfigs.SASL_LOGIN_CALLBACK_HANDLER_CLASS, "your.OAuthCallbackHandler");
        
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath);
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword);
        
        // =========================================
        // Schema Registry with Bearer Token
        // =========================================
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("bearer.auth.credentials.source", "STATIC_TOKEN");
        props.put("bearer.auth.token", oauthToken);
        
        props.put("auto.register.schemas", false);
        props.put("use.latest.version", false);
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        return new KafkaProducer<>(props);
    }

    // =========================================================================
    // Consumer Creation
    // =========================================================================

    /**
     * Creates a consumer for local development.
     */
    public <V> KafkaConsumer<String, V> createConsumerPlaintext(String groupId) {
        Properties props = new Properties();
        
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("specific.avro.reader", true);
        
        return new KafkaConsumer<>(props);
    }

    /**
     * Prints a summary of available authentication options.
     */
    public static void printAuthenticationOptions() {
        log.info("=== Confluent Platform Authentication Options ===");
        log.info("");
        log.info("1. PLAINTEXT (Development Only)");
        log.info("   - No authentication");
        log.info("   - NEVER use in production");
        log.info("");
        log.info("2. SSL/TLS (mTLS)");
        log.info("   - Certificate-based authentication");
        log.info("   - Requires keystore (client cert) and truststore");
        log.info("   - Common in enterprise deployments");
        log.info("");
        log.info("3. SASL/PLAIN");
        log.info("   - Username/password in clear text (use with SSL)");
        log.info("   - Simple but credentials visible in config");
        log.info("");
        log.info("4. SASL/SCRAM");
        log.info("   - Salted Challenge Response");
        log.info("   - More secure than PLAIN");
        log.info("   - Recommended for containerized deployments");
        log.info("");
        log.info("5. SASL/GSSAPI (Kerberos)");
        log.info("   - Enterprise single sign-on");
        log.info("   - Complex setup, requires KDC");
        log.info("");
        log.info("6. OAUTHBEARER (RBAC)");
        log.info("   - OAuth 2.0 tokens");
        log.info("   - Modern, flexible authorization");
        log.info("   - Integrates with identity providers");
    }

    public static void main(String[] args) {
        printAuthenticationOptions();
        
        // Example: Local development setup
        ConfluentPlatformSetup localSetup = new ConfluentPlatformSetup(
            "localhost:9092",
            "http://localhost:8081"
        );
        
        log.info("");
        log.info("=== Local Development Example ===");
        log.info("Bootstrap: localhost:9092");
        log.info("Schema Registry: http://localhost:8081");
        log.info("Authentication: PLAINTEXT (no auth)");
        
        // Would create clients like this:
        // KafkaProducer<String, Account> producer = localSetup.createProducerPlaintext();
        // KafkaConsumer<String, Account> consumer = localSetup.createConsumerPlaintext("my-group");
    }
}
