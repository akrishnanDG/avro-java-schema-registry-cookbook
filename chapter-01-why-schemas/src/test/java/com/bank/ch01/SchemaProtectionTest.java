package com.bank.ch01;

import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests demonstrating how Schema Registry compatibility checks prevent breaking changes.
 * 
 * These tests use Avro's built-in compatibility checking, which is the same
 * logic used by Confluent Schema Registry.
 */
class SchemaProtectionTest {

    private static final Logger log = LoggerFactory.getLogger(SchemaProtectionTest.class);

    // Base schema (v1)
    private static final String ACCOUNT_V1 = """
        {
          "type": "record",
          "name": "Account",
          "namespace": "com.bank.ch01",
          "fields": [
            {"name": "accountId", "type": "string"},
            {"name": "balance", "type": "long"}
          ]
        }
        """;

    // =========================================================================
    // BACKWARD Compatible Changes (Consumer upgrade first)
    // =========================================================================

    @Test
    @DisplayName("BACKWARD: Adding field WITH default is allowed")
    void addingFieldWithDefaultIsBackwardCompatible() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "fraudScore", "type": "int", "default": 0}
              ]
            }
            """;
        
        Schema readerSchema = new Schema.Parser().parse(v2);  // New consumer
        Schema writerSchema = new Schema.Parser().parse(ACCOUNT_V1);  // Old producer
        
        var result = SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema);
        
        assertThat(result.getType())
            .as("Adding field with default should be backward compatible")
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
        
        log.info("✓ BACKWARD COMPATIBLE: New consumer (v2) can read old producer (v1) messages");
        log.info("  New field 'fraudScore' uses default value 0 for old messages");
    }

    @Test
    @DisplayName("BACKWARD: Adding field WITHOUT default is NOT allowed")
    void addingFieldWithoutDefaultIsNotBackwardCompatible() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "fraudScore", "type": "int"}
              ]
            }
            """;
        
        Schema readerSchema = new Schema.Parser().parse(v2);  // New consumer
        Schema writerSchema = new Schema.Parser().parse(ACCOUNT_V1);  // Old producer
        
        var result = SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema);
        
        assertThat(result.getType())
            .as("Adding required field should NOT be backward compatible")
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.INCOMPATIBLE);
        
        log.error("✗ NOT BACKWARD COMPATIBLE: New consumer cannot read old messages");
        log.error("  Old messages don't have 'fraudScore' and no default is defined");
        log.error("  Schema Registry would REJECT this registration!");
    }

    // =========================================================================
    // FORWARD Compatible Changes (Producer upgrade first)
    // =========================================================================

    @Test
    @DisplayName("FORWARD: Adding field (any) is allowed - old consumer ignores new fields")
    void addingFieldIsForwardCompatible() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "fraudScore", "type": "int"}
              ]
            }
            """;
        
        Schema readerSchema = new Schema.Parser().parse(ACCOUNT_V1);  // Old consumer
        Schema writerSchema = new Schema.Parser().parse(v2);  // New producer
        
        var result = SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema);
        
        assertThat(result.getType())
            .as("Adding field should be forward compatible")
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
        
        log.info("✓ FORWARD COMPATIBLE: Old consumer (v1) can read new producer (v2) messages");
        log.info("  Old consumer safely ignores the new 'fraudScore' field");
    }

    @Test
    @DisplayName("FORWARD: Removing required field is NOT allowed")
    void removingRequiredFieldIsNotForwardCompatible() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"}
              ]
            }
            """;
        
        Schema readerSchema = new Schema.Parser().parse(ACCOUNT_V1);  // Old consumer wants balance
        Schema writerSchema = new Schema.Parser().parse(v2);  // New producer removed balance
        
        var result = SchemaCompatibility.checkReaderWriterCompatibility(readerSchema, writerSchema);
        
        assertThat(result.getType())
            .as("Removing required field should NOT be forward compatible")
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.INCOMPATIBLE);
        
        log.error("✗ NOT FORWARD COMPATIBLE: Old consumer expects 'balance' field");
        log.error("  New producer removed it, causing deserialization failure");
        log.error("  Schema Registry would REJECT this registration!");
    }

    // =========================================================================
    // FULL Compatible Changes (Both directions)
    // =========================================================================

    @Test
    @DisplayName("FULL: Only adding optional fields with defaults is FULL compatible")
    void onlyOptionalFieldsWithDefaultsAreFullCompatible() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "fraudScore", "type": "int", "default": 0}
              ]
            }
            """;
        
        Schema v1Schema = new Schema.Parser().parse(ACCOUNT_V1);
        Schema v2Schema = new Schema.Parser().parse(v2);
        
        // Check backward compatibility (new reader, old writer)
        var backwardResult = SchemaCompatibility.checkReaderWriterCompatibility(v2Schema, v1Schema);
        
        // Check forward compatibility (old reader, new writer)  
        var forwardResult = SchemaCompatibility.checkReaderWriterCompatibility(v1Schema, v2Schema);
        
        assertThat(backwardResult.getType())
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
        assertThat(forwardResult.getType())
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE);
        
        log.info("✓ FULL COMPATIBLE: Works in both directions");
        log.info("  New consumer reads old messages (uses default for fraudScore)");
        log.info("  Old consumer reads new messages (ignores fraudScore)");
    }

    // =========================================================================
    // Type Changes (Always breaking)
    // =========================================================================

    @Test
    @DisplayName("Type changes break compatibility")
    void typeChangesBreakCompatibility() {
        String v2 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.ch01",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "string"}
              ]
            }
            """;
        
        Schema v1Schema = new Schema.Parser().parse(ACCOUNT_V1);
        Schema v2Schema = new Schema.Parser().parse(v2);
        
        // Neither direction is compatible when type changes
        var backwardResult = SchemaCompatibility.checkReaderWriterCompatibility(v2Schema, v1Schema);
        var forwardResult = SchemaCompatibility.checkReaderWriterCompatibility(v1Schema, v2Schema);
        
        assertThat(backwardResult.getType())
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.INCOMPATIBLE);
        assertThat(forwardResult.getType())
            .isEqualTo(SchemaCompatibility.SchemaCompatibilityType.INCOMPATIBLE);
        
        log.error("✗ TYPE CHANGE: Changing 'balance' from long to string breaks ALL compatibility");
        log.error("  This is why Schema Registry compatibility checking is essential!");
    }

    // =========================================================================
    // Deployment Order Rules
    // =========================================================================

    @Test
    @DisplayName("Deployment order depends on compatibility mode")
    void deploymentOrderRules() {
        log.info("=== Deployment Order Rules ===");
        log.info("");
        log.info("BACKWARD mode (default):");
        log.info("  1. Deploy CONSUMERS first (they can read old messages)");
        log.info("  2. Deploy PRODUCERS second (new messages have new fields)");
        log.info("  Example: Adding field with default value");
        log.info("");
        log.info("FORWARD mode:");
        log.info("  1. Deploy PRODUCERS first (start sending new format)");
        log.info("  2. Deploy CONSUMERS second (they'll see new messages)");
        log.info("  Example: Removing a field that had a default");
        log.info("");
        log.info("FULL mode:");
        log.info("  → Deploy in any order - both directions are compatible");
        log.info("  Most restrictive but safest for rolling deployments");
        log.info("");
        log.info("TRANSITIVE modes:");
        log.info("  → Compatibility checked against ALL previous versions, not just latest");
        log.info("  Use when consumers might read very old messages");
    }
}
