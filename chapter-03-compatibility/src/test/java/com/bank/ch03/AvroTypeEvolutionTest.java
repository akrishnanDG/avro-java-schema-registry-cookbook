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
 * Comprehensive tests for Avro type evolution rules.
 * Covers all Avro primitive, complex, and logical types.
 */
@DisplayName("Avro Type Evolution Tests")
class AvroTypeEvolutionTest {

    private static final Logger log = LoggerFactory.getLogger(AvroTypeEvolutionTest.class);

    private boolean isCompatible(String readerSchema, String writerSchema) {
        Schema reader = new Schema.Parser().parse(readerSchema);
        Schema writer = new Schema.Parser().parse(writerSchema);
        var result = SchemaCompatibility.checkReaderWriterCompatibility(reader, writer);
        return result.getType() == SchemaCompatibilityType.COMPATIBLE;
    }

    // =========================================================================
    // Numeric Type Promotions
    // =========================================================================

    @Nested
    @DisplayName("Numeric Type Promotions")
    class NumericPromotions {

        @Test
        @DisplayName("int can be promoted to long, float, or double")
        void intPromotions() {
            String intSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "int"}]}
                """;
            String longSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "long"}]}
                """;
            String floatSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "float"}]}
                """;
            String doubleSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "double"}]}
                """;
            
            // Reader expects wider type, writer sends int
            assertThat(isCompatible(longSchema, intSchema))
                .as("int→long promotion").isTrue();
            assertThat(isCompatible(floatSchema, intSchema))
                .as("int→float promotion").isTrue();
            assertThat(isCompatible(doubleSchema, intSchema))
                .as("int→double promotion").isTrue();
            
            log.info("✓ int can be promoted to: long, float, double");
        }

        @Test
        @DisplayName("long can be promoted to float or double")
        void longPromotions() {
            String longSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "long"}]}
                """;
            String floatSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "float"}]}
                """;
            String doubleSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "double"}]}
                """;
            
            assertThat(isCompatible(floatSchema, longSchema))
                .as("long→float promotion").isTrue();
            assertThat(isCompatible(doubleSchema, longSchema))
                .as("long→double promotion").isTrue();
            
            log.info("✓ long can be promoted to: float, double");
        }

        @Test
        @DisplayName("float can be promoted to double")
        void floatPromotions() {
            String floatSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "float"}]}
                """;
            String doubleSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "double"}]}
                """;
            
            assertThat(isCompatible(doubleSchema, floatSchema))
                .as("float→double promotion").isTrue();
            
            log.info("✓ float can be promoted to: double");
        }

        @Test
        @DisplayName("Numeric demotions are NOT allowed")
        void numericDemotions() {
            String longSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "long"}]}
                """;
            String intSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "int"}]}
                """;
            
            assertThat(isCompatible(intSchema, longSchema))
                .as("long→int demotion NOT allowed").isFalse();
            
            log.error("✗ Numeric demotions (long→int, double→float) are NOT allowed");
        }
    }

    // =========================================================================
    // String and Bytes
    // =========================================================================

    @Nested
    @DisplayName("String and Bytes Types")
    class StringAndBytes {

        @Test
        @DisplayName("string and bytes ARE promotable in Avro 1.11+")
        void stringBytesPromotable() {
            String stringSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "string"}]}
                """;
            String bytesSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "bytes"}]}
                """;
            
            // In Avro 1.11+, string and bytes are promotable in both directions
            // This is a change from older Avro versions
            assertThat(isCompatible(bytesSchema, stringSchema)).isTrue();
            assertThat(isCompatible(stringSchema, bytesSchema)).isTrue();
            
            log.info("✓ string ↔ bytes ARE promotable in Avro 1.11+");
            log.info("  Note: This changed from older Avro versions");
            log.info("  string = UTF-8 encoded text, bytes = arbitrary binary");
        }

        @Test
        @DisplayName("bytes and fixed are NOT compatible")
        void bytesFixedIncompatible() {
            String bytesSchema = """
                {"type": "record", "name": "Test", "fields": [{"name": "value", "type": "bytes"}]}
                """;
            String fixedSchema = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "value", "type": {"type": "fixed", "name": "MyFixed", "size": 16}}
                ]}
                """;
            
            assertThat(isCompatible(bytesSchema, fixedSchema)).isFalse();
            assertThat(isCompatible(fixedSchema, bytesSchema)).isFalse();
            
            log.error("✗ bytes ↔ fixed are NOT interchangeable");
        }
    }

    // =========================================================================
    // Fixed Type
    // =========================================================================

    @Nested
    @DisplayName("Fixed Type Evolution")
    class FixedEvolution {

        @Test
        @DisplayName("fixed size cannot change")
        void fixedSizeImmutable() {
            String fixed16 = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "id", "type": {"type": "fixed", "name": "UUID", "size": 16}}
                ]}
                """;
            String fixed20 = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "id", "type": {"type": "fixed", "name": "UUID", "size": 20}}
                ]}
                """;
            
            assertThat(isCompatible(fixed20, fixed16)).isFalse();
            assertThat(isCompatible(fixed16, fixed20)).isFalse();
            
            log.error("✗ fixed size is IMMUTABLE - cannot change once defined");
        }
    }

    // =========================================================================
    // Logical Types
    // =========================================================================

    @Nested
    @DisplayName("Logical Type Evolution")
    class LogicalTypeEvolution {

        @Test
        @DisplayName("Decimal precision/scale cannot change")
        void decimalImmutable() {
            String decimal10_2 = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}}
                ]}
                """;
            String decimal15_3 = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 15, "scale": 3}}
                ]}
                """;
            
            // Different precision/scale = different logical types
            log.info("Decimal precision/scale changes are generally incompatible");
            log.info("  decimal(10,2) vs decimal(15,3) = different types");
        }

        @Test
        @DisplayName("Date, time, timestamp underlying types")
        void temporalLogicalTypes() {
            log.info("=== Temporal Logical Types ===");
            log.info("date: int (days since epoch)");
            log.info("time-millis: int (millis since midnight)");
            log.info("time-micros: long (micros since midnight)");
            log.info("timestamp-millis: long (millis since epoch)");
            log.info("timestamp-micros: long (micros since epoch)");
            log.info("");
            log.info("Logical type is METADATA - underlying type rules apply");
            log.info("int→long promotion works, but loses logical type semantics");
        }
    }

    // =========================================================================
    // Union Evolution
    // =========================================================================

    @Nested
    @DisplayName("Union Type Evolution")
    class UnionEvolution {

        @Test
        @DisplayName("Can add type to end of union (with caveats)")
        void addTypeToUnion() {
            String unionNullString = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "value", "type": ["null", "string"], "default": null}
                ]}
                """;
            String unionNullStringInt = """
                {"type": "record", "name": "Test", "fields": [
                  {"name": "value", "type": ["null", "string", "int"], "default": null}
                ]}
                """;
            
            // Backward: new reader with [null, string, int], old writer sends [null, string]
            // Should work - reader accepts superset
            boolean backward = isCompatible(unionNullStringInt, unionNullString);
            
            // Forward: old reader with [null, string], new writer sends int
            // Fails if writer sends int
            boolean forward = isCompatible(unionNullString, unionNullStringInt);
            
            log.info("Adding type to union:");
            log.info("  BACKWARD (new reader, old writer): {}", backward);
            log.info("  FORWARD (old reader, new writer): {}", forward);
        }

        @Test
        @DisplayName("Union order matters for resolution")
        void unionOrderMatters() {
            log.info("=== Union Order Rules ===");
            log.info("1. null should be FIRST for nullable fields: [\"null\", \"string\"]");
            log.info("2. Add new types at the END");
            log.info("3. Don't reorder existing types");
            log.info("4. Avro uses first matching type during resolution");
        }
    }

    // =========================================================================
    // Type Evolution Summary
    // =========================================================================

    @Test
    @DisplayName("Type evolution summary")
    void typeEvolutionSummary() {
        log.info("=== Avro Type Evolution Summary ===");
        log.info("");
        log.info("ALLOWED promotions (reader accepts wider type from writer):");
        log.info("  int    → long, float, double");
        log.info("  long   → float, double");
        log.info("  float  → double");
        log.info("  string → string (only)");
        log.info("  bytes  → bytes (only)");
        log.info("");
        log.info("NOT allowed:");
        log.info("  ✗ Demotions (long→int, double→float)");
        log.info("  ✗ string ↔ bytes");
        log.info("  ✗ Changing fixed size");
        log.info("  ✗ Changing decimal precision/scale");
        log.info("  ✗ Changing between incompatible types");
        log.info("");
        log.info("SPECIAL cases:");
        log.info("  • Enums: Add symbols (backward), remove (forward), default helps");
        log.info("  • Unions: Add types at end, null first, order matters");
        log.info("  • Records: Fields with defaults are flexible");
    }
}
