package com.bank.ch03;

import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests demonstrating TRANSITIVE compatibility modes.
 * 
 * TRANSITIVE modes check compatibility against ALL previous versions, not just the latest.
 * 
 * Modes:
 * - BACKWARD_TRANSITIVE: New schema must read ALL old data
 * - FORWARD_TRANSITIVE: ALL old schemas must read new data
 * - FULL_TRANSITIVE: Both directions with all versions
 * 
 * Use case: When consumers might read very old messages (long retention, replay scenarios).
 */
@DisplayName("TRANSITIVE Compatibility Tests")
class TransitiveCompatibilityTest {

    private static final Logger log = LoggerFactory.getLogger(TransitiveCompatibilityTest.class);

    // =========================================================================
    // Multi-Version Chain Tests
    // =========================================================================

    @Test
    @DisplayName("Schema evolution chain: v1 → v2 → v3")
    void schemaEvolutionChain() {
        // Version 1: Original schema
        String v1 = """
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
        
        // Version 2: Add optional field
        String v2 = """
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
        
        // Version 3: Add another optional field
        String v3 = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.test",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "currency", "type": "string", "default": "USD"},
                {"name": "status", "type": ["null", "string"], "default": null}
              ]
            }
            """;
        
        Schema schemaV1 = new Schema.Parser().parse(v1);
        Schema schemaV2 = new Schema.Parser().parse(v2);
        Schema schemaV3 = new Schema.Parser().parse(v3);
        
        log.info("=== Schema Evolution Chain ===");
        log.info("v1: accountId, balance");
        log.info("v2: + currency (default 'USD')");
        log.info("v3: + status (nullable, default null)");
        
        // BACKWARD_TRANSITIVE: v3 reader must read v1 AND v2 data
        var v3ReadsV1 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV3, schemaV1);
        var v3ReadsV2 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV3, schemaV2);
        
        assertThat(v3ReadsV1.getType()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
        assertThat(v3ReadsV2.getType()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
        
        log.info("");
        log.info("BACKWARD_TRANSITIVE check (v3 reader):");
        log.info("  v3 reads v1: {} ✓", v3ReadsV1.getType());
        log.info("  v3 reads v2: {} ✓", v3ReadsV2.getType());
        
        // FORWARD_TRANSITIVE: v1 AND v2 readers must read v3 data
        var v1ReadsV3 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV1, schemaV3);
        var v2ReadsV3 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV2, schemaV3);
        
        assertThat(v1ReadsV3.getType()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
        assertThat(v2ReadsV3.getType()).isEqualTo(SchemaCompatibilityType.COMPATIBLE);
        
        log.info("");
        log.info("FORWARD_TRANSITIVE check (v3 writer):");
        log.info("  v1 reads v3: {} ✓", v1ReadsV3.getType());
        log.info("  v2 reads v3: {} ✓", v2ReadsV3.getType());
        
        log.info("");
        log.info("This chain is FULL_TRANSITIVE compatible!");
    }

    @Test
    @DisplayName("Breaking transitive compatibility")
    void breakingTransitiveCompatibility() {
        // Version 1
        String v1 = """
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
        
        // Version 2: Add field WITH default
        String v2 = """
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
        
        // Version 3: Remove the default from currency (MISTAKE!)
        // This seems backward compatible with v2, but breaks with v1
        String v3Bad = """
            {
              "type": "record",
              "name": "Account",
              "namespace": "com.bank.test",
              "fields": [
                {"name": "accountId", "type": "string"},
                {"name": "balance", "type": "long"},
                {"name": "currency", "type": "string"}
              ]
            }
            """;
        
        Schema schemaV1 = new Schema.Parser().parse(v1);
        Schema schemaV2 = new Schema.Parser().parse(v2);
        Schema schemaV3Bad = new Schema.Parser().parse(v3Bad);
        
        // Non-transitive check: v3 vs v2 only
        var v3ReadsV2 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV3Bad, schemaV2);
        
        // Transitive check: v3 vs v1
        var v3ReadsV1 = SchemaCompatibility.checkReaderWriterCompatibility(schemaV3Bad, schemaV1);
        
        log.info("=== Breaking Transitive Compatibility ===");
        log.info("");
        log.info("v1: accountId, balance");
        log.info("v2: + currency (default 'USD')");
        log.info("v3: currency WITHOUT default (MISTAKE!)");
        log.info("");
        log.info("Non-transitive check (v3 vs v2 only):");
        log.info("  v3 reads v2: {}", v3ReadsV2.getType());
        log.info("");
        log.info("Transitive check (v3 vs v1):");
        log.info("  v3 reads v1: {} ← FAILS!", v3ReadsV1.getType());
        
        assertThat(v3ReadsV1.getType())
            .as("v3 cannot read v1 - currency has no default and v1 doesn't have it")
            .isEqualTo(SchemaCompatibilityType.INCOMPATIBLE);
        
        log.info("");
        log.info("LESSON: Non-transitive mode would allow v3, but consumers");
        log.info("reading old v1 messages would CRASH!");
        log.info("");
        log.info("Use TRANSITIVE modes when consumers might read old messages:");
        log.info("  - Long retention periods");
        log.info("  - Event sourcing / replay scenarios");
        log.info("  - Disaster recovery from old backups");
    }

    @Test
    @DisplayName("When to use TRANSITIVE modes")
    void whenToUseTransitive() {
        log.info("=== When to Use TRANSITIVE Modes ===");
        log.info("");
        log.info("Use NON-TRANSITIVE (BACKWARD, FORWARD, FULL) when:");
        log.info("  - Short retention period (< 7 days)");
        log.info("  - Consumers only read recent messages");
        log.info("  - Frequent schema changes needed");
        log.info("  - Simpler compatibility checking");
        log.info("");
        log.info("Use TRANSITIVE (BACKWARD_TRANSITIVE, etc.) when:");
        log.info("  - Long retention period (months/years)");
        log.info("  - Event sourcing / replay scenarios");
        log.info("  - Consumers might read very old messages");
        log.info("  - Disaster recovery from historical data");
        log.info("  - Regulatory requirements for data history");
        log.info("");
        log.info("Trade-off:");
        log.info("  NON-TRANSITIVE = More flexibility, less safety");
        log.info("  TRANSITIVE = Less flexibility, maximum safety");
        log.info("");
        log.info("RECOMMENDATION: Start with BACKWARD (Confluent's default)");
        log.info("");
        log.info("Why BACKWARD is the default:");
        log.info("  - New consumers must read old messages (process existing backlog)");
        log.info("  - Topics retain data for days/weeks — consumers must handle all of it");
        log.info("  - BACKWARD guarantees new consumers can always read old data");
        log.info("");
        log.info("Add TRANSITIVE only when you have long retention or replay requirements.");
    }

    @Test
    @DisplayName("Compatibility mode summary")
    void compatibilityModeSummary() {
        log.info("=== Compatibility Mode Summary ===");
        log.info("");
        log.info("| Mode                 | Checks Against | Deploy Order  |");
        log.info("|----------------------|----------------|---------------|");
        log.info("| NONE                 | Nothing        | Any (unsafe)  |");
        log.info("| BACKWARD             | Latest         | Consumer first|");
        log.info("| FORWARD              | Latest         | Producer first|");
        log.info("| FULL                 | Latest         | Any           |");
        log.info("| BACKWARD_TRANSITIVE  | All versions   | Consumer first|");
        log.info("| FORWARD_TRANSITIVE   | All versions   | Producer first|");
        log.info("| FULL_TRANSITIVE      | All versions   | Any           |");
        log.info("");
        log.info("PRODUCTION RECOMMENDATIONS:");
        log.info("  Default: BACKWARD (start here, handles 90% of changes)");
        log.info("  Multi-team: FULL (when you can't coordinate deploys)");
        log.info("  Long retention: Add _TRANSITIVE (replay, event sourcing)");
        log.info("  Development: NONE (only for rapid iteration)");
        log.info("");
        log.info("Don't over-engineer: FULL_TRANSITIVE is rarely needed.");
    }
}
