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
 * Tests demonstrating FULL compatibility rules.
 * 
 * FULL compatibility means: BOTH backward AND forward compatible.
 * New consumers can read old data AND old consumers can read new data.
 * 
 * This is the most restrictive mode but safest for production:
 * - Can ONLY add/remove OPTIONAL fields with defaults
 * - Cannot change types
 * - Cannot add/remove enum symbols (without defaults on both sides)
 */
@DisplayName("FULL Compatibility Tests")
class FullCompatibilityTest {

    private static final Logger log = LoggerFactory.getLogger(FullCompatibilityTest.class);

    private boolean isBackwardCompatible(String newSchema, String oldSchema) {
        Schema reader = new Schema.Parser().parse(newSchema);
        Schema writer = new Schema.Parser().parse(oldSchema);
        var result = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        return result.getType() == SchemaCompatibilityType.COMPATIBLE;
    }

    private boolean isForwardCompatible(String newSchema, String oldSchema) {
        Schema reader = new Schema.Parser().parse(oldSchema);
        Schema writer = new Schema.Parser().parse(newSchema);
        var result = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        return result.getType() == SchemaCompatibilityType.COMPATIBLE;
    }

    private boolean isFullyCompatible(String newSchema, String oldSchema) {
        return isBackwardCompatible(newSchema, oldSchema) 
            && isForwardCompatible(newSchema, oldSchema);
    }

    // =========================================================================
    // The Only Safe Changes
    // =========================================================================

    @Nested
    @DisplayName("FULL Compatible Changes (Safe)")
    class SafeChanges {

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
        @DisplayName("Adding optional field WITH default is FULL compatible")
        void addingOptionalFieldWithDefaultIsFullCompatible() {
            String newSchema = """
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
            
            boolean backward = isBackwardCompatible(newSchema, BASE_SCHEMA);
            boolean forward = isForwardCompatible(newSchema, BASE_SCHEMA);
            
            assertThat(backward).as("BACKWARD: new reader, old data").isTrue();
            assertThat(forward).as("FORWARD: old reader, new data").isTrue();
            assertThat(isFullyCompatible(newSchema, BASE_SCHEMA)).isTrue();
            
            log.info("✓ Adding optional field with default IS FULL compatible");
            log.info("  BACKWARD: new consumer uses default for old messages");
            log.info("  FORWARD: old consumer ignores new field");
        }

        @Test
        @DisplayName("Adding nullable field (union with null) is FULL compatible")
        void addingNullableFieldIsFullCompatible() {
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"},
                    {"name": "balance", "type": "long"},
                    {"name": "email", "type": ["null", "string"], "default": null}
                  ]
                }
                """;
            
            assertThat(isFullyCompatible(newSchema, BASE_SCHEMA)).isTrue();
            
            log.info("✓ Adding nullable field (with null default) IS FULL compatible");
        }

        @Test
        @DisplayName("Removing optional field WITH default is FULL compatible")
        void removingOptionalFieldWithDefaultIsFullCompatible() {
            String baseWithOptional = """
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
            
            assertThat(isFullyCompatible(newSchema, baseWithOptional)).isTrue();
            
            log.info("✓ Removing optional field (had default) IS FULL compatible");
            log.info("  Old consumer uses default when new message lacks field");
        }
    }

    // =========================================================================
    // Breaking Changes
    // =========================================================================

    @Nested
    @DisplayName("FULL Incompatible Changes")
    class BreakingChanges {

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
        @DisplayName("Adding required field (no default) breaks FULL compatibility")
        void addingRequiredFieldBreaksFull() {
            String newSchema = """
                {
                  "type": "record",
                  "name": "Account",
                  "namespace": "com.bank.test",
                  "fields": [
                    {"name": "accountId", "type": "string"},
                    {"name": "balance", "type": "long"},
                    {"name": "riskLevel", "type": "int"}
                  ]
                }
                """;
            
            boolean backward = isBackwardCompatible(newSchema, BASE_SCHEMA);
            boolean forward = isForwardCompatible(newSchema, BASE_SCHEMA);
            
            assertThat(backward).as("BACKWARD fails: old data lacks required field").isFalse();
            assertThat(forward).as("FORWARD passes: old reader ignores new field").isTrue();
            
            log.error("✗ Adding required field (no default) is NOT FULL compatible");
            log.error("  Backward fails - old messages don't have riskLevel");
        }

        @Test
        @DisplayName("Removing required field breaks FULL compatibility")
        void removingRequiredFieldBreaksFull() {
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
            
            boolean backward = isBackwardCompatible(newSchema, BASE_SCHEMA);
            boolean forward = isForwardCompatible(newSchema, BASE_SCHEMA);
            
            assertThat(backward).as("BACKWARD passes: new reader ignores balance").isTrue();
            assertThat(forward).as("FORWARD fails: old reader expects balance").isFalse();
            
            log.error("✗ Removing required field is NOT FULL compatible");
            log.error("  Forward fails - old consumer expects balance");
        }

        @Test
        @DisplayName("Type promotion (int→long) breaks FULL compatibility")
        void typePromotionBreaksFull() {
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
            
            boolean backward = isBackwardCompatible(newSchema, oldSchema);
            boolean forward = isForwardCompatible(newSchema, oldSchema);
            
            log.info("int→long: BACKWARD={}, FORWARD={}", backward, forward);
            
            // int→long is backward compatible but not forward
            assertThat(isFullyCompatible(newSchema, oldSchema)).isFalse();
            
            log.error("✗ Type promotion (int→long) is NOT FULL compatible");
            log.error("  Forward fails - old reader (int) can't read new writer (long)");
        }

        @Test
        @DisplayName("Adding enum symbol breaks FULL compatibility")
        void addingEnumSymbolBreaksFull() {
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
            
            assertThat(isFullyCompatible(newSchema, oldSchema)).isFalse();
            
            log.error("✗ Adding enum symbol is NOT FULL compatible");
            log.error("  Forward fails - old reader can't handle FROZEN");
        }
    }

    // =========================================================================
    // Production Recommendation
    // =========================================================================

    @Test
    @DisplayName("FULL compatibility is recommended for production")
    void fullCompatibilityRecommendation() {
        log.info("=== FULL Compatibility Production Recommendation ===");
        log.info("");
        log.info("FULL compatibility is the SAFEST mode for production:");
        log.info("");
        log.info("Benefits:");
        log.info("  ✓ Deploy in ANY order (producers or consumers first)");
        log.info("  ✓ Blue-green deployments work safely");
        log.info("  ✓ Rollbacks are always safe");
        log.info("  ✓ Mixed versions in cluster work correctly");
        log.info("");
        log.info("The ONLY safe changes:");
        log.info("  ✓ Add optional field WITH default");
        log.info("  ✓ Remove optional field (that had default)");
        log.info("  ✓ Add nullable union field with null default");
        log.info("");
        log.info("Everything else requires careful migration planning.");
    }
}
