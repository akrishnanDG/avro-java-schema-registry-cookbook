# Chapter 8: Production Bulletproofing Patterns

This chapter covers essential production patterns for Schema Registry: CI/CD integration, version pinning, and graceful degradation.

## CI/CD Schema Registration

**Never register schemas from application code.** Registration belongs in CI/CD pipelines using the Schema Registry REST API.

> **Environment setup**: See [Schema Registration](../README.md#schema-registration-cicd) in the main README for all environment options.

### Using curl

```bash
# Set environment (local Docker, Confluent Platform, or Confluent Cloud)
export SR_URL="http://localhost:8081"
# export SR_URL="https://psrc-xxxxx.region.aws.confluent.cloud"  # Confluent Cloud
# export SR_AUTH="$API_KEY:$API_SECRET"                          # Add for Cloud/Platform

# Step 1: Test compatibility BEFORE registering (fail CI if incompatible)
curl -s -X POST "$SR_URL/compatibility/subjects/my-topic-value/versions/latest?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Account\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}' \
  | jq -e '.is_compatible == true' || exit 1

# Step 2: Register the schema (always use ?normalize=true)
curl -s -X POST "$SR_URL/subjects/my-topic-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Account\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}' \
  | jq '.id'
```

### GitHub Actions Example

```yaml
- name: Test Schema Compatibility
  run: |
    COMPAT=$(curl -s -X POST "${{ secrets.SR_URL }}/compatibility/subjects/$SUBJECT/versions/latest?normalize=true" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -u "${{ secrets.SR_API_KEY }}:${{ secrets.SR_API_SECRET }}" \
      -d @src/main/avro/Account.json)
    
    if [[ $(echo $COMPAT | jq -r '.is_compatible') != "true" ]]; then
      echo "Schema incompatible!"
      exit 1
    fi

- name: Register Schema
  run: |
    curl -X POST "${{ secrets.SR_URL }}/subjects/$SUBJECT/versions?normalize=true" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -u "${{ secrets.SR_API_KEY }}:${{ secrets.SR_API_SECRET }}" \
      -d @src/main/avro/Account.json
```

## Schema Version Pinning

Use `use.schema.id` to pin producers to a specific schema version:

```java
Properties props = new Properties();
props.put("schema.registry.url", schemaRegistryUrl);
props.put("auto.register.schemas", false);

// Pin to exact schema version
props.put("use.schema.id", 42);
```

### Blue-Green Deployment

1. Register new schema v2 (ID: 43) via CI/CD
2. Deploy "green" producers pinned to ID 43
3. "Blue" producers still use ID 42
4. Verify green instances working correctly
5. Shift all traffic to green
6. Instant rollback available by reverting to ID 42

## Graceful Degradation

Continue processing during Schema Registry outages:

```java
ResilientSchemaRegistryClient client = new ResilientSchemaRegistryClient(url);

// Pre-warm cache at startup
client.prewarmCache(42, 43, 44);

// During SR outage, returns cached schema
ParsedSchema schema = client.getSchemaById(42);
```

### Behavior During Outage

| Scenario | Behavior |
|----------|----------|
| SR Up | Fetch from SR, cache locally |
| SR Down + Schema Cached | Return cached schema |
| SR Down + Not Cached | Exception (no degradation possible) |

## Project Structure

```
chapter-08-production/
└── src/main/java/
    └── com/bank/ch08/
        ├── ResilientSchemaRegistryClient.java  # Cache + retry for SR outages
        └── VersionPinnedProducer.java          # Blue-green deployment pattern
```

## Running the Demos

```bash
# First, register a schema via curl (see environment setup above)
curl -s -X POST "$SR_URL/subjects/production-test-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"Account\",\"namespace\":\"com.bank.ch08\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"balance\",\"type\":\"long\"}]}"}'

# Version pinning demo
mvn exec:java -Dexec.mainClass="com.bank.ch08.VersionPinnedProducer"

# Resilient client demo
mvn exec:java -Dexec.mainClass="com.bank.ch08.ResilientSchemaRegistryClient"
```

## Best Practices

1. **Register schemas in CI/CD** - Never from application code
2. **Test compatibility before registration** - Fail builds on incompatibility
3. **Pin schema versions for deployments** - Use `use.schema.id`
4. **Pre-warm schema cache** - During application startup
5. **Monitor cache stats** - Track hit rates for resilience

## Next Chapter

[Chapter 9: Schema Design Best Practices](../chapter-09-best-practices/README.md) - Documentation, defaults, naming conventions, and folder structure.
