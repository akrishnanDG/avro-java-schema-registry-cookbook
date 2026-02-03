package com.bank.ch02;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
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
 * Demonstrates using GenericRecord for schema-agnostic Avro processing.
 * 
 * <h2>When to Use GenericRecord</h2>
 * <ul>
 *   <li>Building generic data pipelines that process any schema</li>
 *   <li>Schema exploration and debugging tools</li>
 *   <li>When schema is not known at compile time</li>
 *   <li>Rapid prototyping before generating specific classes</li>
 * </ul>
 * 
 * <h2>Drawbacks</h2>
 * <ul>
 *   <li>No compile-time type safety - field name typos cause runtime errors</li>
 *   <li>No IDE autocomplete for field access</li>
 *   <li>Slightly slower due to reflection-based field access</li>
 *   <li>More verbose code with explicit type casting</li>
 * </ul>
 * 
 * <h2>Production Recommendation</h2>
 * <p>Reserve GenericRecord for tooling and pipelines. Use SpecificRecord for 
 * business applications.</p>
 */
public class GenericRecordDemo {

    private static final Logger log = LoggerFactory.getLogger(GenericRecordDemo.class);

    // Define schema inline for demonstration
    // In production, load from .avsc file or Schema Registry
    private static final String ACCOUNT_SCHEMA_JSON = """
        {
          "type": "record",
          "name": "Account",
          "namespace": "com.bank.ch02.generic",
          "fields": [
            {"name": "accountId", "type": "string"},
            {"name": "balance", "type": "long"},
            {"name": "currency", "type": "string", "default": "USD"},
            {"name": "ownerName", "type": "string"},
            {"name": "openedAt", "type": {"type": "long", "logicalType": "timestamp-millis"}}
          ]
        }
        """;

    private final String bootstrapServers;
    private final String schemaRegistryUrl;
    private final Schema accountSchema;

    public GenericRecordDemo(String bootstrapServers, String schemaRegistryUrl) {
        this.bootstrapServers = bootstrapServers;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.accountSchema = new Schema.Parser().parse(ACCOUNT_SCHEMA_JSON);
    }

    /**
     * Produces a GenericRecord - useful when schema is dynamic or for generic tooling.
     */
    public void produceGenericRecord(String topic, String accountId, long balance, String ownerName) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put("schema.registry.url", schemaRegistryUrl);
        // PRODUCTION: Schemas must be pre-registered via curl (see README.md)
        props.put("auto.register.schemas", false);

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props)) {
            // Create GenericRecord manually
            GenericRecord record = new GenericData.Record(accountSchema);
            
            // Field access by string name - NO compile-time checking
            record.put("accountId", accountId);       // Typo here would be runtime error
            record.put("balance", balance);
            record.put("currency", "USD");
            record.put("ownerName", ownerName);
            record.put("openedAt", Instant.now().toEpochMilli());
            
            producer.send(new ProducerRecord<>(topic, accountId, record), (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send GenericRecord", exception);
                } else {
                    log.info("Sent GenericRecord: accountId={}, balance={}", accountId, balance);
                }
            });
            
            producer.flush();
        }
    }

    /**
     * Consumes as GenericRecord - schema is discovered from Schema Registry at runtime.
     */
    public void consumeGenericRecords(String topic, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // IMPORTANT: specific.avro.reader=false returns GenericRecord
        props.put("specific.avro.reader", false);

        try (KafkaConsumer<String, GenericRecord> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            
            log.info("Consuming GenericRecords from topic: {}", topic);
            int recordCount = 0;
            int maxRecords = 10;
            
            while (recordCount < maxRecords) {
                ConsumerRecords<String, GenericRecord> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, GenericRecord> consumerRecord : records) {
                    GenericRecord value = consumerRecord.value();
                    processGenericRecord(value);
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
     * Process a GenericRecord - demonstrates dynamic field access.
     */
    private void processGenericRecord(GenericRecord record) {
        // Get schema from the record itself
        Schema schema = record.getSchema();
        log.info("Processing record of type: {}.{}", 
            schema.getNamespace(), schema.getName());
        
        // Field access returns Object - must cast
        Object accountId = record.get("accountId");   // Returns Object
        Object balance = record.get("balance");       // Returns Object
        
        // Type-unsafe access - runtime errors possible
        String accountIdStr = (String) accountId;
        Long balanceLong = (Long) balance;
        
        log.info("  accountId: {} ({})", accountIdStr, accountId.getClass().getSimpleName());
        log.info("  balance: {} ({})", balanceLong, balance.getClass().getSimpleName());
        
        // Dynamic schema exploration - useful for generic tools
        log.info("  All fields:");
        for (Schema.Field field : schema.getFields()) {
            Object value = record.get(field.name());
            log.info("    {}: {} = {}", 
                field.name(), 
                field.schema().getType(),
                value);
        }
    }

    /**
     * Demonstrates schema introspection - useful for data exploration tools.
     */
    public void demonstrateSchemaIntrospection(GenericRecord record) {
        Schema schema = record.getSchema();
        
        log.info("=== Schema Introspection ===");
        log.info("Full name: {}", schema.getFullName());
        log.info("Doc: {}", schema.getDoc());
        log.info("Fields:");
        
        for (Schema.Field field : schema.getFields()) {
            log.info("  {} : {} (default: {})", 
                field.name(),
                field.schema().toString(),
                field.hasDefaultValue() ? field.defaultVal() : "none");
        }
    }

    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String schemaRegistryUrl = "http://localhost:8081";
        String topic = "account-events-generic";

        GenericRecordDemo demo = new GenericRecordDemo(bootstrapServers, schemaRegistryUrl);
        
        // Produce some records
        demo.produceGenericRecord(topic, "ACC001", 10000L, "John Doe");
        demo.produceGenericRecord(topic, "ACC002", 25000L, "Jane Smith");
        
        // Consume and process
        demo.consumeGenericRecords(topic, "generic-demo-" + System.currentTimeMillis());
    }
}
