# Chapter 1: Why Schemas Are Non-Negotiable

This chapter demonstrates the critical importance of schema governance in Kafka systems by showing what goes wrong without it, and how Schema Registry prevents these failures.

## The Problem: Kafka Without Schema Governance

When teams use Kafka without schema governance, they face three categories of failures:

### Failure Mode 1: Silent Data Loss
- Producer adds a new field (e.g., `fraudScore`)
- Consumer doesn't know about it
- Critical business data is silently ignored
- **Impact**: Missed fraud alerts, incomplete analytics, compliance violations

### Failure Mode 2: Deserialization Exceptions
- Producer changes a field type (long → string)
- Producer removes a required field
- Consumer crashes at runtime
- **Impact**: Service outages, data pipeline failures

### Failure Mode 3: Type/Field Confusion
- Producer reorders fields
- Consumer reads wrong values into wrong fields
- Data corruption that's hard to detect
- **Impact**: Financial calculation errors, data integrity issues

## The Solution: Schema Registry

Schema Registry prevents all three failure modes:

1. **Schemas registered BEFORE messages are sent** - Contract is established first
2. **4-byte schema ID prefix** - Every message identifies its schema
3. **Compatibility checks** - Breaking changes are rejected at registration time
4. **Schema caching** - Consumers always know how to deserialize

## Running the Demos

### Prerequisites

```bash
# Start the local Confluent Platform
cd ../docker
docker compose up -d
```

### Step 1: Register Schemas

Before running any demos, register the schemas via curl.

> **Environment setup**: See [Schema Registration](../README.md#schema-registration-cicd) in the main README for Confluent Cloud and Platform authentication.

```bash
# Set environment (local Docker, Confluent Platform, or Confluent Cloud)
export SR_URL="http://localhost:8081"          # Local Docker
# export SR_URL="https://psrc-xxx.aws.confluent.cloud"  # Confluent Cloud
# export SR_AUTH="$API_KEY:$API_SECRET"        # Add for Cloud/Platform

# Register AccountV1 schema (always use ?normalize=true)
curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"AccountV1\",\"namespace\":\"com.bank.ch01\",\"fields\":[{\"name\":\"accountId\",\"type\":\"string\"},{\"name\":\"balance\",\"type\":\"long\"}]}"}'

# Verify registration
curl -s "$SR_URL/subjects/account-events-value/versions/latest" ${SR_AUTH:+-u "$SR_AUTH"} | jq
```

### Demo 1: The Disaster Without Schemas

```bash
# Terminal 1: Start the v1 consumer
mvn exec:java -Dexec.mainClass="com.bank.ch01.noscema.NoSchemaConsumerV1"

# Terminal 2: Produce v1 messages
mvn exec:java -Dexec.mainClass="com.bank.ch01.noscema.NoSchemaProducerV1"

# Terminal 3: Produce v2 messages (with fraudScore)
mvn exec:java -Dexec.mainClass="com.bank.ch01.noscema.NoSchemaProducerV2"
```

Watch the consumer log - it will show warnings about silently ignoring `fraudScore`.

### Demo 2: The Solution With Schema Registry

```bash
# Terminal 1: Produce with Avro
mvn exec:java -Dexec.mainClass="com.bank.ch01.withschema.AvroSchemaProducer"

# Terminal 2: Consume with Avro
mvn exec:java -Dexec.mainClass="com.bank.ch01.withschema.AvroSchemaConsumer"
```

## Running the Tests

```bash
# Run all chapter 1 tests
mvn test

# Run specific test class
mvn test -Dtest=BreakageScenarioTest
mvn test -Dtest=SchemaProtectionTest
```

## Key Insights

### The 4-Byte Schema ID Prefix

Every Avro message serialized by the Confluent serializer has this format:

```
[0x00][schema_id (4 bytes)][avro_binary_data]
```

- Byte 0: Magic byte (always 0x00)
- Bytes 1-4: Schema ID (big-endian integer)
- Remaining: Avro binary-encoded data

This ID is **immutable** - once assigned, it never changes. This is the contract.

### Compatibility Modes Summary

| Mode | Consumer Upgrade | Producer Upgrade | Use Case |
|------|------------------|------------------|----------|
| BACKWARD | First | Second | Adding optional fields |
| FORWARD | Second | First | Removing fields with defaults |
| FULL | Either | Either | Maximum safety |
| NONE | N/A | N/A | Development only |

### Production Rules

1. **NEVER use Kafka without Schema Registry** - The demos in this chapter prove why
2. **ALWAYS register schemas in CI/CD** - Not from application code
3. **ALWAYS use BACKWARD or FULL compatibility** - Safest for production
4. **ALWAYS add default values to new fields** - Enables backward compatibility

## Project Structure

```
chapter-01-why-schemas/
├── src/main/avro/
│   └── com/bank/ch01/
│       ├── AccountV1.avsc          # Initial schema
│       └── AccountV2.avsc          # Evolved schema
├── src/main/java/
│   └── com/bank/ch01/
│       ├── noscema/                # ANTI-PATTERN demos
│       │   ├── NoSchemaProducerV1.java
│       │   ├── NoSchemaProducerV2.java
│       │   └── NoSchemaConsumerV1.java
│       └── withschema/             # CORRECT approach
│           ├── AvroSchemaProducer.java
│           └── AvroSchemaConsumer.java
└── src/test/java/
    └── com/bank/ch01/
        ├── BreakageScenarioTest.java
        └── SchemaProtectionTest.java
```

## Next Chapter

[Chapter 2: Java Application Setup and SerDes](../chapter-02-java-setup/README.md) - Learn about GenericRecord vs SpecificRecord, schema normalization, and production SerDes configuration.
