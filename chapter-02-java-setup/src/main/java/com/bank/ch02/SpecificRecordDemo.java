package com.bank.ch02;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

/**
 * Demonstrates using SpecificRecord (generated Avro classes) for type-safe Kafka processing.
 * 
 * <h2>When to Use SpecificRecord (RECOMMENDED)</h2>
 * <ul>
 *   <li>All production business applications</li>
 *   <li>When schema is known at compile time</li>
 *   <li>When type safety is important</li>
 *   <li>When IDE support (autocomplete, refactoring) is desired</li>
 * </ul>
 * 
 * <h2>Benefits</h2>
 * <ul>
 *   <li>Compile-time type checking - typos become compile errors</li>
 *   <li>IDE autocomplete for all fields</li>
 *   <li>Builder pattern for safe object construction</li>
 *   <li>Better performance - direct field access vs reflection</li>
 *   <li>Cleaner, more maintainable code</li>
 * </ul>
 * 
 * <h2>Setup Required</h2>
 * <p>Add avro-maven-plugin to pom.xml to generate Java classes from .avsc files.
 * Classes are generated in target/generated-sources/avro/</p>
 */
public class SpecificRecordDemo {

    private static final Logger log = LoggerFactory.getLogger(SpecificRecordDemo.class);

    private final String bootstrapServers;
    private final String schemaRegistryUrl;

    public SpecificRecordDemo(String bootstrapServers, String schemaRegistryUrl) {
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    /**
     * Produces using the generated Account class - fully type-safe.
     */
    public void produceSpecificRecord(String topic, String accountId, long balance, String ownerName) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        props.put("schema.registry.url", schemaRegistryUrl);
        props.put("auto.register.schemas", true);  // For demo - false in production
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());

        try (KafkaProducer<String, Account> producer = new KafkaProducer<>(props)) {
            // Type-safe builder pattern - compiler catches errors
            Account account = Account.newBuilder()
                .setAccountId(accountId)
                .setBalance(balance)
                .setCurrency("USD")  // IDE autocomplete works here!
                .setStatus(AccountStatus.ACTIVE)
                .setOwnerName(ownerName)
                .setOpenedAt(Instant.now())
                .setMetadata(Map.of("source", "SpecificRecordDemo"))
                .build();
            
            // Compile error if you try:
            // account.setBalance("not a number");  // Won't compile!
            // account.setNonExistentField("x");    // Won't compile!
            
            producer.send(new ProducerRecord<>(topic, accountId, account), (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send SpecificRecord", exception);
                } else {
                    log.info("Sent Account: id={}, balance={}, status={}", 
                        account.getAccountId(),
                        account.getBalance(),
                        account.getStatus());
                }
            });
            
            producer.flush();
        }
    }

    /**
     * Consumes as the generated Account class - fully type-safe.
     */
    public void consumeSpecificRecords(String topic, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // IMPORTANT: specific.avro.reader=true returns generated class
        props.put("specific.avro.reader", true);

        try (KafkaConsumer<String, Account> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            
            log.info("Consuming Account records from topic: {}", topic);
            int recordCount = 0;
            int maxRecords = 10;
            
            while (recordCount < maxRecords) {
                ConsumerRecords<String, Account> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, Account> consumerRecord : records) {
                    Account account = consumerRecord.value();
                    processAccount(account);
                    recordCount++;
                }
                
                if (records.isEmpty()) {
                    log.info("No more records, consumed {} total", recordCount);
                    break;
                }
            }
        }
    }

    /**
     * Process an Account - demonstrates type-safe field access.
     */
    private void processAccount(Account account) {
        // Type-safe getters - IDE autocomplete works!
        String accountId = account.getAccountId();      // Returns String
        long balance = account.getBalance();            // Returns long (primitive)
        AccountStatus status = account.getStatus();     // Returns enum
        Instant openedAt = account.getOpenedAt();       // Returns Instant
        
        // No casting needed, compile-time type checking
        log.info("Processing Account:");
        log.info("  ID: {}", accountId);
        log.info("  Balance: {} {}", balance, account.getCurrency());
        log.info("  Status: {}", status);
        log.info("  Owner: {}", account.getOwnerName());
        log.info("  Opened: {}", openedAt);
        
        // Business logic with type safety
        if (status == AccountStatus.SUSPENDED) {
            log.warn("Account {} is suspended!", accountId);
        }
        
        if (balance < 0) {
            log.error("Account {} has negative balance: {}", accountId, balance);
        }
        
        // Enum comparison is type-safe
        switch (status) {
            case ACTIVE -> log.info("Account is active and ready for transactions");
            case PENDING -> log.info("Account is pending activation");
            case SUSPENDED -> log.warn("Account is suspended - contact support");
            case CLOSED -> log.info("Account has been closed");
            case UNKNOWN -> log.warn("Unknown account status");
        }
        
        // Optional fields are handled properly
        Map<String, String> metadata = account.getMetadata();
        if (metadata != null && !metadata.isEmpty()) {
            log.info("  Metadata: {}", metadata);
        }
    }

    /**
     * Demonstrates the difference between GenericRecord and SpecificRecord.
     */
    public void compareGenericVsSpecific() {
        log.info("=== GenericRecord vs SpecificRecord Comparison ===");
        log.info("");
        log.info("GenericRecord:");
        log.info("  Object value = record.get(\"balance\");  // Returns Object");
        log.info("  long balance = (Long) value;             // Cast required");
        log.info("  record.get(\"balanse\");                  // Typo = runtime null/error");
        log.info("");
        log.info("SpecificRecord (Account):");
        log.info("  long balance = account.getBalance();     // Returns long directly");
        log.info("  account.getBalanse();                    // Typo = compile error!");
        log.info("");
        log.info("RECOMMENDATION: Always use SpecificRecord for business applications.");
        log.info("Reserve GenericRecord for schema-agnostic tooling.");
    }

    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String schemaRegistryUrl = "http://localhost:8081";
        String topic = "account-events";

        SpecificRecordDemo demo = new SpecificRecordDemo(bootstrapServers, schemaRegistryUrl);
        
        // Show the comparison
        demo.compareGenericVsSpecific();
        
        // Produce some records
        demo.produceSpecificRecord(topic, "ACC001", 10000L, "John Doe");
        demo.produceSpecificRecord(topic, "ACC002", 25000L, "Jane Smith");
        demo.produceSpecificRecord(topic, "ACC003", -500L, "Bob Wilson");  // Negative balance
        
        // Consume and process
        demo.consumeSpecificRecords(topic, "specific-demo-" + System.currentTimeMillis());
    }
}
