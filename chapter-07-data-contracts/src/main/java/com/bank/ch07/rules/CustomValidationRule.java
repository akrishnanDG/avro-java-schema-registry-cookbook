package com.bank.ch07.rules;

import org.apache.avro.specific.SpecificRecord;

/**
 * Interface for custom validation rules that can be applied to Avro records.
 * 
 * <p>Use this when CEL expressions can't express your business logic,
 * such as:</p>
 * <ul>
 *   <li>Luhn checksum for credit cards</li>
 *   <li>Cross-field validation requiring external lookups</li>
 *   <li>Complex business rules with multiple conditions</li>
 * </ul>
 *
 * @param <T> Type of the Avro record being validated
 */
public interface CustomValidationRule<T extends SpecificRecord> {

    /**
     * Returns the name of this rule for logging and metrics.
     */
    String getName();

    /**
     * Validates the record.
     *
     * @param record The Avro record to validate
     * @return true if validation passes, false otherwise
     */
    boolean validate(T record);

    /**
     * Returns an error message when validation fails.
     *
     * @param record The record that failed validation
     * @return Human-readable error message
     */
    String getErrorMessage(T record);

    /**
     * Returns the action to take when validation fails.
     */
    FailureAction getFailureAction();

    /**
     * Actions to take when a validation rule fails.
     */
    enum FailureAction {
        /**
         * Throw exception, fail the operation.
         * Use for critical business rule violations.
         */
        ERROR,

        /**
         * Send to dead-letter queue for manual review.
         * Use for recoverable violations that need human attention.
         */
        DLQ,

        /**
         * Log warning but continue processing.
         * Use for soft constraints or monitoring.
         */
        LOG_WARN,

        /**
         * Silently skip the record.
         * Use sparingly - data loss risk.
         */
        SKIP
    }
}
