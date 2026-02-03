package com.bank.ch07.rules;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Executes custom validation rules against Avro records.
 * 
 * <p>Handles different failure actions:</p>
 * <ul>
 *   <li>ERROR - Throws ValidationException</li>
 *   <li>DLQ - Sends to dead-letter queue</li>
 *   <li>LOG_WARN - Logs warning and continues</li>
 *   <li>SKIP - Silently skips the record</li>
 * </ul>
 *
 * @param <T> Type of the Avro record being validated
 */
public class RuleExecutor<T extends SpecificRecord> {

    private static final Logger log = LoggerFactory.getLogger(RuleExecutor.class);

    private final List<CustomValidationRule<T>> rules;
    private final KafkaProducer<String, T> dlqProducer;
    private final String dlqTopic;

    /**
     * Creates a RuleExecutor with DLQ support.
     *
     * @param rules       List of validation rules to execute
     * @param dlqProducer Producer for sending failed records to DLQ
     * @param dlqTopic    Topic name for the dead-letter queue
     */
    public RuleExecutor(
            List<CustomValidationRule<T>> rules,
            KafkaProducer<String, T> dlqProducer,
            String dlqTopic) {
        this.rules = rules;
        this.dlqProducer = dlqProducer;
        this.dlqTopic = dlqTopic;
    }

    /**
     * Creates a RuleExecutor without DLQ support.
     * DLQ actions will be treated as LOG_WARN.
     */
    public RuleExecutor(List<CustomValidationRule<T>> rules) {
        this(rules, null, null);
    }

    /**
     * Validates record against all rules.
     *
     * @param record The record to validate
     * @param key    The record key (for DLQ)
     * @return true if record should be sent to main topic, false if it was DLQ'd or skipped
     * @throws ValidationException if any rule fails with ERROR action
     */
    public boolean executeRules(T record, String key) {
        for (CustomValidationRule<T> rule : rules) {
            if (!rule.validate(record)) {
                String errorMsg = rule.getErrorMessage(record);
                
                switch (rule.getFailureAction()) {
                    case ERROR:
                        log.error("Rule '{}' failed with ERROR: {}", rule.getName(), errorMsg);
                        throw new ValidationException(rule.getName(), errorMsg);
                        
                    case DLQ:
                        log.warn("Rule '{}' failed, sending to DLQ: {}", rule.getName(), errorMsg);
                        sendToDLQ(record, key, rule.getName(), errorMsg);
                        return false;
                        
                    case LOG_WARN:
                        log.warn("Rule '{}' failed (continuing): {}", rule.getName(), errorMsg);
                        // Continue to next rule
                        break;
                        
                    case SKIP:
                        log.debug("Rule '{}' failed, skipping record", rule.getName());
                        return false;
                }
            }
        }
        return true;
    }

    /**
     * Simplified validation without key.
     */
    public boolean executeRules(T record) {
        return executeRules(record, null);
    }

    private void sendToDLQ(T record, String key, String ruleName, String errorMessage) {
        if (dlqProducer == null || dlqTopic == null) {
            log.warn("DLQ not configured, treating as LOG_WARN");
            return;
        }

        ProducerRecord<String, T> dlqRecord = new ProducerRecord<>(dlqTopic, key, record);
        
        // Add headers with failure metadata
        dlqRecord.headers().add(new RecordHeader("failed-rule", 
            ruleName.getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader("error-message", 
            errorMessage.getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader("failed-at", 
            Instant.now().toString().getBytes(StandardCharsets.UTF_8)));

        dlqProducer.send(dlqRecord, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send to DLQ", exception);
            } else {
                log.info("Sent to DLQ: topic={}, partition={}", 
                    metadata.topic(), metadata.partition());
            }
        });
    }

    /**
     * Exception thrown when a rule fails with ERROR action.
     */
    public static class ValidationException extends RuntimeException {
        private final String ruleName;

        public ValidationException(String ruleName, String message) {
            super(String.format("Rule '%s' failed: %s", ruleName, message));
            this.ruleName = ruleName;
        }

        public String getRuleName() {
            return ruleName;
        }
    }
}
