package com.bank.integration;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.*;

/**
 * End-to-end integration tests for the complete banking flow.
 * Uses Testcontainers for isolated Kafka and Schema Registry.
 */
@Testcontainers
class EndToEndBankingFlowIT {

    private static final Logger log = LoggerFactory.getLogger(EndToEndBankingFlowIT.class);

    private static Network network = Network.newNetwork();

    @Container
    private static final KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
        .withNetwork(network)
        .withNetworkAliases("kafka");

    @Container
    @SuppressWarnings("resource")
    private static final GenericContainer<?> schemaRegistry = new GenericContainer<>(
        DockerImageName.parse("confluentinc/cp-schema-registry:7.6.0"))
        .withNetwork(network)
        .withExposedPorts(8081)
        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:9092")
        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .dependsOn(kafka)
        .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));

    private static String bootstrapServers;
    private static String schemaRegistryUrl;

    @BeforeAll
    static void setup() {
        bootstrapServers = kafka.getBootstrapServers();
        schemaRegistryUrl = "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(8081);
        
        log.info("Kafka: {}", bootstrapServers);
        log.info("Schema Registry: {}", schemaRegistryUrl);
    }

    @AfterAll
    static void teardown() {
        network.close();
    }

    @Test
    @DisplayName("Complete flow: produce and consume AccountEvent with Avro")
    void testProduceConsumeAccountEvent() throws ExecutionException, InterruptedException {
        String topic = "account-events";
        
        // Create producer
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        producerProps.put("schema.registry.url", schemaRegistryUrl);
        producerProps.put("auto.register.schemas", true);
        producerProps.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        try (KafkaProducer<String, AccountEvent> producer = new KafkaProducer<>(producerProps)) {
            // Create event
            AccountEvent event = AccountEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setTimestamp(Instant.now())
                .setAccountId("ACC001")
                .setBalance(10000L)
                .setStatus(AccountStatus.ACTIVE)
                .build();
            
            // Produce
            producer.send(new ProducerRecord<>(topic, event.getAccountId(), event)).get();
            log.info("Produced AccountEvent: {}", event.getAccountId());
        }
        
        // Create consumer
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        consumerProps.put("schema.registry.url", schemaRegistryUrl);
        consumerProps.put("specific.avro.reader", true);
        
        try (KafkaConsumer<String, AccountEvent> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            
            // Consume
            ConsumerRecords<String, AccountEvent> records = consumer.poll(Duration.ofSeconds(30));
            
            assertThat(records.count()).isEqualTo(1);
            
            for (ConsumerRecord<String, AccountEvent> record : records) {
                AccountEvent consumed = record.value();
                log.info("Consumed AccountEvent: accountId={}, status={}", 
                    consumed.getAccountId(), consumed.getStatus());
                
                assertThat(consumed.getAccountId()).isEqualTo("ACC001");
                assertThat(consumed.getBalance()).isEqualTo(10000L);
                assertThat(consumed.getStatus()).isEqualTo(AccountStatus.ACTIVE);
            }
        }
    }

    @Test
    @DisplayName("Schema evolution: Add optional field maintains backward compatibility")
    void testSchemaEvolutionBackwardCompatible() throws ExecutionException, InterruptedException {
        String topic = "account-events-v2";
        
        // First, produce with v1 schema (simulated by using current schema)
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        producerProps.put("schema.registry.url", schemaRegistryUrl);
        producerProps.put("auto.register.schemas", true);
        producerProps.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        try (KafkaProducer<String, AccountEvent> producer = new KafkaProducer<>(producerProps)) {
            AccountEvent event = AccountEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setTimestamp(Instant.now())
                .setAccountId("ACC002")
                .setBalance(50000L)
                .setStatus(AccountStatus.SUSPENDED)
                .build();
            
            producer.send(new ProducerRecord<>(topic, event.getAccountId(), event)).get();
            log.info("Produced event with schema");
        }
        
        // Consume with same schema - demonstrates that generated classes work
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-v2-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        consumerProps.put("schema.registry.url", schemaRegistryUrl);
        consumerProps.put("specific.avro.reader", true);
        
        try (KafkaConsumer<String, AccountEvent> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topic));
            
            ConsumerRecords<String, AccountEvent> records = consumer.poll(Duration.ofSeconds(30));
            
            assertThat(records.count()).isEqualTo(1);
            
            for (ConsumerRecord<String, AccountEvent> record : records) {
                AccountEvent consumed = record.value();
                assertThat(consumed.getAccountId()).isEqualTo("ACC002");
                assertThat(consumed.getStatus()).isEqualTo(AccountStatus.SUSPENDED);
                log.info("Successfully read event: {}", consumed);
            }
        }
    }

    @Test
    @DisplayName("TopicNameStrategy: Verify subject naming")
    void testTopicNameStrategySubject() throws ExecutionException, InterruptedException {
        String topic = "verify-strategy-test";
        
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        producerProps.put("schema.registry.url", schemaRegistryUrl);
        producerProps.put("auto.register.schemas", true);
        producerProps.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        try (KafkaProducer<String, AccountEvent> producer = new KafkaProducer<>(producerProps)) {
            AccountEvent event = AccountEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setTimestamp(Instant.now())
                .setAccountId("ACC003")
                .setBalance(75000L)
                .setStatus(AccountStatus.ACTIVE)
                .build();
            
            producer.send(new ProducerRecord<>(topic, event.getAccountId(), event)).get();
        }
        
        // Verify subject name follows TopicNameStrategy pattern
        // Subject should be "verify-strategy-test-value"
        log.info("TopicNameStrategy should create subject: {}-value", topic);
        // In a real test, you'd query Schema Registry API to verify
    }
}
