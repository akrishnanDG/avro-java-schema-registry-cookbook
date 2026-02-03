package com.bank.ch07;

import com.bank.ch07.rules.CustomValidationRule;
import com.bank.ch07.rules.RuleExecutor;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

/**
 * A Kafka producer wrapper that executes validation rules before sending.
 * 
 * <p>Usage example:</p>
 * <pre>
 * List<CustomValidationRule<Transaction>> rules = List.of(
 *     new PositiveAmountRule(),
 *     new ValidAccountRule(accountService)
 * );
 * 
 * ValidatingProducer<Transaction> producer = new ValidatingProducer<>(
 *     kafkaProducer, 
 *     new RuleExecutor<>(rules, dlqProducer, "transactions-dlq")
 * );
 * 
 * producer.send("transactions", tx.getTransactionId(), transaction);
 * </pre>
 *
 * @param <T> Type of the Avro record
 */
public class ValidatingProducer<T extends SpecificRecord> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ValidatingProducer.class);

    private final KafkaProducer<String, T> producer;
    private final RuleExecutor<T> ruleExecutor;

    public ValidatingProducer(
            KafkaProducer<String, T> producer,
            RuleExecutor<T> ruleExecutor) {
        this.producer = producer;
        this.ruleExecutor = ruleExecutor;
    }

    /**
     * Creates a ValidatingProducer with rules but no DLQ.
     */
    public ValidatingProducer(
            KafkaProducer<String, T> producer,
            List<CustomValidationRule<T>> rules) {
        this(producer, new RuleExecutor<>(rules));
    }

    /**
     * Validates and sends a record.
     *
     * @param topic Topic to send to
     * @param key   Message key
     * @param value Record to validate and send
     * @return Future with metadata, or completed with null if DLQ'd/skipped
     */
    public Future<RecordMetadata> send(String topic, String key, T value) {
        log.debug("Validating record before sending to {}", topic);
        
        // Execute all rules
        boolean shouldSend = ruleExecutor.executeRules(value, key);
        
        if (shouldSend) {
            log.debug("Validation passed, sending to {}", topic);
            return producer.send(new ProducerRecord<>(topic, key, value));
        } else {
            log.debug("Record was DLQ'd or skipped");
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Validates and sends without a key.
     */
    public Future<RecordMetadata> send(String topic, T value) {
        return send(topic, null, value);
    }

    /**
     * Flushes any buffered records.
     */
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }

    // =========================================================================
    // Builder for convenience
    // =========================================================================

    public static <T extends SpecificRecord> Builder<T> builder(KafkaProducer<String, T> producer) {
        return new Builder<>(producer);
    }

    public static class Builder<T extends SpecificRecord> {
        private final KafkaProducer<String, T> mainProducer;
        private List<CustomValidationRule<T>> rules = List.of();
        private KafkaProducer<String, T> dlqProducer;
        private String dlqTopic;

        private Builder(KafkaProducer<String, T> mainProducer) {
            this.mainProducer = mainProducer;
        }

        public Builder<T> withRules(List<CustomValidationRule<T>> rules) {
            this.rules = rules;
            return this;
        }

        @SafeVarargs
        public final Builder<T> withRules(CustomValidationRule<T>... rules) {
            this.rules = List.of(rules);
            return this;
        }

        public Builder<T> withDLQ(KafkaProducer<String, T> dlqProducer, String dlqTopic) {
            this.dlqProducer = dlqProducer;
            this.dlqTopic = dlqTopic;
            return this;
        }

        public ValidatingProducer<T> build() {
            RuleExecutor<T> executor;
            if (dlqProducer != null && dlqTopic != null) {
                executor = new RuleExecutor<>(rules, dlqProducer, dlqTopic);
            } else {
                executor = new RuleExecutor<>(rules);
            }
            return new ValidatingProducer<>(mainProducer, executor);
        }
    }
}
