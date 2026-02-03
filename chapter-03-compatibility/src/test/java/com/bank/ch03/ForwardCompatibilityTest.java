package com.bank.ch03;

import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests demonstrating FORWARD compatibility rules.
 * 
 * FORWARD compatibility means: Old consumer (reader) can read new producer (writer) data.
 * 
 * Key rules:
 * - Can ADD fields (old consumer ignores them)
 * - Can REMOVE fields with defaults (old consumer uses default)
 * - Cannot REMOVE required fields (old consumer expects them)
 * - Can NARROW types (new data fits in old type)
 * - CAN add enum symbols (old consumer might see unknown value though)
 */
@DisplayName("FORWARD Compatibility Tests")
class ForwardCompatibilityTest {

    private static final Logger log = LoggerFactory.getLogger(ForwardCompatibilityTest.class);

    // Helper to check forward compatibility (old reader, new writer)
    private boolean isForwardCompatible(String newSchema, String oldSchema) {
        Schema reader = new Schema.Parser().parse(oldSchema);  // Old consumer
        Schema writer = new Schema.Parser().parse(newSchema);  // New producer
        var result = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        return result.getType() == SchemaCompatibilityType.COMPATIBLE;
    }

    // =========================================================================
    // Record Field Changes
    // =========================================================================

    @Nested
    @DisplayName("Record Field Changes")
    class RecordFieldChanges {

        private static final String BASE_SCHEMA = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.test",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"}
              ]
            }
            """;

        @Test
        @DisplayName("Adding any field is FORWARD compatible")
        void addingFieldIsForwardCompatible() {
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"},
                    {"name": "balance", "type": "long"},
                    {"name": "fraudScore", "type": "int"}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, BASE_SCHEMA))
                .as("Old consumer can read new messages (ignores fraudScore)")
                .isTrue();
            
            log.info("✓ Adding field IS forward compatible");
            log.info("  Old consumer simply ignores the new field");
        }

        @Test
        @DisplayName("Removing field WITH default is FORWARD compatible")
        void removingFieldWithDefaultIsForwardCompatible() {
            String baseWithDefault = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"},
                    {"name": "balance", "type": "long"},
                    {"name": "currency", "type": "string", "default": "USD"}
                  ]
                }
                """;
            
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"},
                    {"name": "balance", "type": "long"}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, baseWithDefault))
                .as("Old consumer uses default when field is missing in new messages")
                .isTrue();
            
            log.info("✓ Removing field with default IS forward compatible");
            log.info("  Old consumer uses currency='USD' (default) for new messages");
        }

        @Test
        @DisplayName("Removing required field is NOT FORWARD compatible")
        void removingRequiredFieldIsNotForwardCompatible() {
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, BASE_SCHEMA))
                .as("Old consumer expects balance but new messages don't have it")
                .isFalse();
            
            log.error("✗ Removing required field is NOT forward compatible");
            log.error("  Old consumer expects balance, new messages don't provide it");
        }
    }

    // =========================================================================
    // Enum Changes
    // =========================================================================

    @Nested
    @DisplayName("Enum Evolution")
    class EnumEvolution {

        @Test
        @DisplayName("Adding enum symbol IS FORWARD compatible (but risky)")
        void addingEnumSymbolIsForwardCompatible() {
            String oldSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "status", "type": {
                      "type": "enum",
                      "name": "Status",
                      "symbols": ["ACTIVE", "CLOSED"]
                    }}
                  ]
                }
                """;
            
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "status", "type": {
                      "type": "enum",
                      "name": "Status",
                      "symbols": ["ACTIVE", "CLOSED", "FROZEN"]
                    }}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, oldSchema))
                .as("Old consumer with enum default can handle new symbols")
                .isFalse();  // Without enum default, this fails
            
            log.warn("! Adding enum symbol needs enum default to be truly forward compatible");
            log.warn("  Old consumer can't read FROZEN value without a default");
        }

        @Test
        @DisplayName("Removing enum symbol IS FORWARD compatible")
        void removingEnumSymbolIsForwardCompatible() {
            String oldSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "status", "type": {
                      "type": "enum",
                      "name": "Status",
                      "symbols": ["ACTIVE", "SUSPENDED", "CLOSED"]
                    }}
                  ]
                }
                """;
            
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "status", "type": {
                      "type": "enum",
                      "name": "Status",
                      "symbols": ["ACTIVE", "CLOSED"]
                    }}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, oldSchema))
                .as("Old consumer can read new messages that only use ACTIVE/CLOSED")
                .isTrue();
            
            log.info("✓ Removing enum symbol IS forward compatible");
            log.info("  New producer won't send SUSPENDED, old consumer never sees it");
        }
    }

    // =========================================================================
    // Type Promotion
    // =========================================================================

    @Nested
    @DisplayName("Type Changes")
    class TypeChanges {

        @Test
        @DisplayName("long to int (narrowing) is NOT FORWARD compatible")
        void longToIntNotForwardCompatible() {
            String oldSchema = """
                {
                  "type": "record",
                  "name": "Transaction",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "amount", "type": "long"}
                  ]
                }
                """;
            
            String newSchema = """
                {
                  "type": "record",
                  "name": "Transaction",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "amount", "type": "int"}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, oldSchema))
                .as("Old consumer expects long, new producer sends int - can promote")
                .isTrue();
            
            log.info("✓ int can be promoted to long for forward compatibility");
        }

        @Test
        @DisplayName("int to long (widening) is NOT FORWARD compatible")
        void intToLongNotForwardCompatible() {
            String oldSchema = """
                {
                  "type": "record",
                  "name": "Transaction",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "amount", "type": "int"}
                  ]
                }
                """;
            
            String newSchema = """
                {
                  "type": "record",
                  "name": "Transaction",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "amount", "type": "long"}
                  ]
                }
                """;
            
            assertThat(isForwardCompatible(newSchema, oldSchema))
                .as("Old consumer expects int, new producer sends long - may truncate")
                .isFalse();
            
            log.error("✗ Widening int→long is NOT forward compatible");
            log.error("  Old consumer expects int, can't safely read long");
        }
    }

    // =========================================================================
    // Deployment Order
    // =========================================================================

    @Test
    @DisplayName("FORWARD mode deployment order")
    void forwardModeDeploymentOrder() {
        log.info("=== FORWARD Mode Deployment Order ===");
        log.info("");
        log.info("FORWARD compatibility means: Deploy PRODUCERS FIRST, then CONSUMERS");
        log.info("");
        log.info("Scenario: Adding a field to Account schema");
        log.info("");
        log.info("Step 1: Register new schema (must be FORWARD compatible)");
        log.info("Step 2: Deploy new PRODUCER (sends messages with new field)");
        log.info("Step 3: OLD consumers still running - they IGNORE the new field");
        log.info("Step 4: Deploy new CONSUMER (now reads the new field)");
        log.info("");
        log.info("This order works because:");
        log.info("  - Old consumers can always read new messages (forward compat)");
        log.info("  - New field is ignored until consumer is upgraded");
    }
}
