package com.bank.ch01;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests demonstrating the three failure modes when using Kafka without schema governance.
 * 
 * These tests don't require a running Kafka cluster - they demonstrate the
 * deserialization problems that occur when schemas change without coordination.
 */
class BreakageScenarioTest {

    private static final Logger log = LoggerFactory.getLogger(BreakageScenarioTest.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    // =========================================================================
    // Failure Mode 1: Silent Data Loss
    // =========================================================================

    @Test
    @DisplayName("Failure Mode 1: Consumer silently ignores new fields (data loss)")
    void demonstrateSilentDataLoss() throws Exception {
        // Producer v2 sends message with new field
        String v2Message = objectMapper.writeValueAsString(Map.of(
            "accountId", "ACC001",
            "balance", 10000L,
            "fraudScore", 85  // NEW FIELD - critical for fraud detection!
        ));
        
        // Consumer v1 deserializes to a simple Map expecting only accountId and balance
        Map<String, Object> parsed = objectMapper.readValue(v2Message, Map.class);
        
        // Consumer's v1 code only knows about these fields
        String accountId = (String) parsed.get("accountId");
        Number balance = (Number) parsed.get("balance");
        
        log.info("Consumer v1 sees: accountId={}, balance={}", accountId, balance);
        
        // The fraudScore is SILENTLY LOST if consumer doesn't know to look for it
        // This is a CRITICAL business failure - fraud alerts are never processed!
        boolean consumerKnowsAboutFraud = false;  // v1 consumer doesn't know about this field
        
        if (!consumerKnowsAboutFraud) {
            // Consumer processes account without fraud check
            log.warn("SILENT DATA LOSS: Consumer processed high-risk account without fraud check!");
            log.warn("fraudScore={} was in the message but ignored", parsed.get("fraudScore"));
        }
        
        // This demonstrates that the code runs successfully but business logic is broken
        assertThat(accountId).isEqualTo("ACC001");
        assertThat(balance.longValue()).isEqualTo(10000L);
        
        // The fraud score was there but ignored!
        assertThat(parsed).containsKey("fraudScore");
        assertThat(parsed.get("fraudScore")).isEqualTo(85);
    }

    // =========================================================================
    // Failure Mode 2: Deserialization Exception
    // =========================================================================

    @Test
    @DisplayName("Failure Mode 2: Type changes cause deserialization failures")
    void demonstrateTypeConfusion() throws Exception {
        // Scenario: Producer changes balance from long to String (bad idea, but it happens)
        String badMessage = objectMapper.writeValueAsString(Map.of(
            "accountId", "ACC001",
            "balance", "10000.00"  // Changed to String - BREAKING CHANGE
        ));
        
        Map<String, Object> parsed = objectMapper.readValue(badMessage, Map.class);
        
        // Consumer code expecting a number
        assertThatThrownBy(() -> {
            // This is what consumer v1 code might look like
            long balance = ((Number) parsed.get("balance")).longValue();  // ClassCastException!
            log.info("Balance: {}", balance);
        })
        .isInstanceOf(ClassCastException.class)
        .hasMessageContaining("String cannot be cast");
        
        log.error("TYPE CONFUSION: Consumer crashed trying to read balance as number");
    }

    @Test
    @DisplayName("Failure Mode 2: Missing required fields cause NullPointerException")
    void demonstrateMissingFieldFailure() throws Exception {
        // Scenario: Producer removes a field that consumer depends on
        String messageWithoutBalance = objectMapper.writeValueAsString(Map.of(
            "accountId", "ACC001"
            // balance field is MISSING
        ));
        
        Map<String, Object> parsed = objectMapper.readValue(messageWithoutBalance, Map.class);
        
        // Consumer code expecting balance to exist
        assertThatThrownBy(() -> {
            long balance = ((Number) parsed.get("balance")).longValue();  // NPE!
            log.info("Balance: {}", balance);
        })
        .isInstanceOf(NullPointerException.class);
        
        log.error("MISSING FIELD: Consumer crashed because expected field was removed");
    }

    // =========================================================================
    // Failure Mode 3: Type Confusion with Binary Formats
    // =========================================================================

    @Test
    @DisplayName("Failure Mode 3: Field reordering breaks positional parsing")
    void demonstrateFieldOrderConfusion() {
        // This simulates what happens with binary formats when field order changes
        // Without schema, consumer might read fields by position
        
        // Original order: [accountId, balance]
        Object[] v1Fields = {"ACC001", 10000L};
        
        // New order: [balance, accountId] - producer "optimized" the order
        Object[] v2Fields = {10000L, "ACC001"};
        
        // Consumer reading by position (as some binary formats do)
        // Position 0 was accountId, now it's balance
        assertThatThrownBy(() -> {
            String accountId = (String) v2Fields[0];  // ClassCastException - it's a Long!
        })
        .isInstanceOf(ClassCastException.class);
        
        log.error("FIELD ORDER CONFUSION: Consumer read wrong field due to reordering");
    }

    // =========================================================================
    // The Solution: With Schema Registry
    // =========================================================================

    @Test
    @DisplayName("How Schema Registry prevents these failures")
    void demonstrateSchemaRegistrySolution() {
        log.info("=== Schema Registry Solution ===");
        
        // 1. Schema is registered BEFORE producer sends messages
        log.info("1. Producer registers schema with Schema Registry");
        log.info("   Schema Registry assigns ID (e.g., 42) to this schema version");
        
        // 2. Every message includes 4-byte schema ID prefix
        log.info("2. Every message starts with [0x00][schema_id_4_bytes][avro_binary_data]");
        log.info("   Example: [0x00][0x00][0x00][0x00][0x2A]... (ID=42)");
        
        // 3. Compatibility check on registration
        log.info("3. When producer tries to register incompatible schema:");
        log.info("   Schema Registry REJECTS it with compatibility error");
        log.info("   Producer deployment fails BEFORE any bad messages are sent");
        
        // 4. Consumer can always deserialize
        log.info("4. Consumer reads schema ID from message");
        log.info("   Fetches schema from Schema Registry (cached locally)");
        log.info("   Deserializes with correct schema - no guessing!");
        
        // 5. Schema evolution is controlled
        log.info("5. Adding fields with defaults = safe (backward compatible)");
        log.info("   Removing required fields = blocked by Schema Registry");
        log.info("   Type changes = blocked by Schema Registry");
        
        // The schema ID is the contract
        log.info("");
        log.info("KEY INSIGHT: The 4-byte schema ID is the immutable contract.");
        log.info("It never changes once assigned, enabling safe evolution.");
    }
}
