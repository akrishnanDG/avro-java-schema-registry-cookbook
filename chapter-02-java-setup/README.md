# Chapter 2: Java Application Setup and SerDes

This chapter covers the foundational setup for Java applications using Confluent Schema Registry, including the critical differences between GenericRecord and SpecificRecord, and production-ready configuration.

## Key Concepts

### GenericRecord vs SpecificRecord

| Aspect | GenericRecord | SpecificRecord (Recommended) |
|--------|---------------|------------------------------|
| Type Safety | None - runtime errors | Full - compile-time checking |
| Field Access | `record.get("fieldName")` returns Object | `account.getFieldName()` returns typed value |
| IDE Support | No autocomplete | Full autocomplete and refactoring |
| Code Generation | Not required | Requires avro-maven-plugin |
| Performance | Slightly slower (reflection) | Faster (direct access) |
| Use Case | Generic tools, data exploration | All production applications |

**Production Rule**: Always use `SpecificRecord` with `specific.avro.reader=true` for business applications.

## Project Structure

```
chapter-02-java-setup/
├── src/main/avro/
│   └── com/bank/ch02/
│       └── Account.avsc              # Sample schema
├── src/main/java/
│   └── com/bank/ch02/
│       ├── GenericRecordDemo.java    # Schema-agnostic processing
│       └── SpecificRecordDemo.java   # Type-safe processing (recommended)
```

## Maven Configuration

### Dependencies (from parent pom.xml)

```xml
<dependencies>
    <!-- Kafka producer/consumer -->
    <dependency>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
    </dependency>
    
    <!-- Confluent Avro Serializer (includes avro + schema-registry-client transitively) -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-avro-serializer</artifactId>
    </dependency>
    
    <!-- Only if using Kafka Streams -->
    <dependency>
        <groupId>io.confluent</groupId>
        <artifactId>kafka-streams-avro-serde</artifactId>
    </dependency>
</dependencies>
```

> **Note**: `kafka-avro-serializer` transitively includes `avro` and `kafka-schema-registry-client`. No need to declare them separately unless you need to pin specific versions.

### Avro Maven Plugin

```xml
<plugin>
    <groupId>org.apache.avro</groupId>
    <artifactId>avro-maven-plugin</artifactId>
    <configuration>
        <sourceDirectory>${project.basedir}/src/main/avro</sourceDirectory>
        <outputDirectory>${project.build.directory}/generated-sources/avro</outputDirectory>
        <stringType>String</stringType>
        <fieldVisibility>private</fieldVisibility>
        <enableDecimalLogicalType>true</enableDecimalLogicalType>
    </configuration>
</plugin>
```

## Running the Demos

### Prerequisites

```bash
# Start local Confluent Platform
cd ../docker
docker compose up -d
```

### Step 1: Register Schemas via curl

**Always register schemas before running applications.** This is how production systems work.

> **Environment setup**: See [Schema Registration](../README.md#schema-registration-cicd) in the main README for environment setup.

```bash
# Set environment (local Docker example)
export SR_URL="http://localhost:8081"
export SR_AUTH=""  # Empty for local, "API_KEY:API_SECRET" for Cloud/Platform

# Register the Account schema for SpecificRecord demo (with normalization)
curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Account\",\"namespace\":\"com.bank.ch02\",\"fields\":[{\"name\":\"accountId\",\"type\":\"string\"},{\"name\":\"ownerName\",\"type\":\"string\"},{\"name\":\"balance\",\"type\":\"long\",\"default\":0},{\"name\":\"status\",\"type\":{\"type\":\"enum\",\"name\":\"AccountStatus\",\"symbols\":[\"UNKNOWN\",\"ACTIVE\",\"PENDING\",\"SUSPENDED\",\"CLOSED\"]},\"default\":\"UNKNOWN\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"USD\"},{\"name\":\"openedAt\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}},{\"name\":\"metadata\",\"type\":{\"type\":\"map\",\"values\":\"string\"},\"default\":{}}]}"}'

# Register schema for GenericRecord demo
curl -s -X POST "$SR_URL/subjects/account-events-generic-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Account\",\"namespace\":\"com.bank.ch02.generic\",\"fields\":[{\"name\":\"accountId\",\"type\":\"string\"},{\"name\":\"balance\",\"type\":\"long\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"USD\"},{\"name\":\"ownerName\",\"type\":\"string\"},{\"name\":\"openedAt\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}}]}"}'

# Verify
curl -s "$SR_URL/subjects" ${SR_AUTH:+-u "$SR_AUTH"} | jq
```

### Step 2: Generate Avro Classes

```bash
# From chapter-02-java-setup directory
mvn generate-sources
```

### Run GenericRecord Demo

```bash
mvn exec:java -Dexec.mainClass="com.bank.ch02.GenericRecordDemo"
```

### Run SpecificRecord Demo

```bash
mvn exec:java -Dexec.mainClass="com.bank.ch02.SpecificRecordDemo"
```

## Schema Normalization

Schema normalization ensures that two semantically identical schemas (with different formatting) receive the same schema ID.

### How It Works

```bash
# Two files with the same schema, different formatting:

# schema-v1.avsc (pretty-printed)
{
  "type": "record",
  "name": "Account",
  "fields": [{"name": "id", "type": "string"}]
}

# schema-v2.avsc (minified, different key order)
{"name":"Account","type":"record","fields":[{"type":"string","name":"id"}]}
```

### Register with Normalization

**Always use `?normalize=true`** when registering schemas:

```bash
# Register first schema
jq -Rs '{schema: .}' schema-v1.avsc | \
  curl -s -X POST "$SR_URL/subjects/my-topic-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @-
# Returns: {"id": 1}

# Register same schema with different formatting
jq -Rs '{schema: .}' schema-v2.avsc | \
  curl -s -X POST "$SR_URL/subjects/my-topic-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @-
# Returns: {"id": 1}  <-- SAME ID (normalization working)
```

**Without `?normalize=true`**, you would get different IDs for the same logical schema.

## Configuration Reference

### Critical Producer Properties

```java
props.put("schema.registry.url", "http://localhost:8081");
props.put("auto.register.schemas", false);        // CI/CD only
props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
```

### Critical Consumer Properties

```java
props.put("schema.registry.url", "http://localhost:8081");
props.put("specific.avro.reader", true);          // Type-safe deserialization
props.put("use.latest.version", true);            // With BACKWARD compatibility
```

## Environment-Specific Setup

### Confluent Cloud

```java
// Kafka authentication
props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
props.put(SaslConfigs.SASL_JAAS_CONFIG, 
    "...PlainLoginModule required username=\"API_KEY\" password=\"API_SECRET\";");

// Schema Registry authentication
props.put("basic.auth.credentials.source", "USER_INFO");
props.put("basic.auth.user.info", "SR_API_KEY:SR_API_SECRET");
```

### Confluent Platform with mTLS

```java
props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "/path/to/keystore.jks");
props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "password");
props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "/path/to/truststore.jks");
```

### Confluent Platform with RBAC

```java
props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
props.put(SaslConfigs.SASL_MECHANISM, "OAUTHBEARER");
props.put("bearer.auth.credentials.source", "STATIC_TOKEN");
props.put("bearer.auth.token", "your-oauth-token");
```

## Best Practices

1. **Always use SpecificRecord** for business applications
2. **Always use `?normalize=true`** when registering via curl
3. **Never auto-register in production** (`auto.register.schemas=false`)
4. **Use TopicNameStrategy** for clear subject naming
5. **Configure appropriate authentication** based on environment

## Next Chapter

[Chapter 3: Avro Type System and Compatibility](../chapter-03-compatibility/README.md) - Deep dive into all Avro types and how each compatibility mode affects schema evolution.
