package com.bank.ch01.withschema;

import com.bank.ch01.AccountV1;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.subject.TopicNameStrategy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * CORRECT APPROACH: Producer that uses Avro with Schema Registry.
 * 
 * <p>Benefits over raw JSON:</p>
 * <ul>
 *   <li>Schema is registered BEFORE messages are sent</li>
 *   <li>4-byte schema ID prefix enables consumers to find the schema</li>
 *   <li>Compatibility checks prevent breaking changes</li>
 *   <li>Type safety from generated Avro classes</li>
 * </ul>
 * 
 * <p>Key insight: The 4-byte schema ID prefix is the immutable contract,
 * not the schema text. This ID never changes once assigned.</p>
 */
public class AvroSchemaProducer {

    private static final Logger log = LoggerFactory.getLogger(AvroSchemaProducer.class);

    private final KafkaProducer<String, AccountV1> producer;
    private final String topic;

    public AvroSchemaProducer(String bootstrapServers, String schemaRegistryUrl, String topic) {
        this.topic = topic;
        
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        
        // Schema Registry configuration
        props.put("schema.registry.url", schemaRegistryUrl);
        
        // PRODUCTION SETTINGS: Schemas must be pre-registered via CI/CD (curl)
        // See README.md for curl commands to register schemas
        props.put("auto.register.schemas", false);  // NEVER true in production
        props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
        
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Sends an account message using the generated Avro class.
     * The message will be prefixed with the 4-byte schema ID.
     */
    public void sendAccount(String accountId, long balance) {
        // Type-safe construction using generated builder
        AccountV1 account = AccountV1.newBuilder()
            .setAccountId(accountId)
            .setBalance(balance)
            .build();
        
        producer.send(new ProducerRecord<>(topic, accountId, account), (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send message", exception);
            } else {
                log.info("Sent account with Avro: id={}, balance={}", accountId, balance);
                log.info("  → Topic: {}, Partition: {}, Offset: {}", 
                    metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    public void flush() {
        producer.flush();
    }

    public void close() {
        producer.close();
    }

    /**
     * Demo: Run this to produce Avro messages with Schema Registry.
     */
    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String schemaRegistryUrl = "http://localhost:8081";
        String topic = "account-events";

        AvroSchemaProducer producer = new AvroSchemaProducer(
            bootstrapServers, schemaRegistryUrl, topic);
        
        try {
            producer.sendAccount("ACC001", 10000L);
            producer.sendAccount("ACC002", 25000L);
            producer.sendAccount("ACC003", 5000L);
            
            producer.flush();
            log.info("Produced 3 Avro account messages with schema governance");
        } finally {
            producer.close();
        }
    }
}
