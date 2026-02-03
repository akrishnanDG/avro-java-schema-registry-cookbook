# Chapter 5: Schema References Done Right

This chapter demonstrates how to use schema references for shared domain objects while maintaining TopicNameStrategy for topic schemas.

## When to Use References

**USE References For:**
- Shared domain objects (Address, Money, AuditInfo)
- Types used across 3+ schemas
- Types that evolve independently
- Clear domain boundaries

**DON'T USE References For:**
- Implementation details
- Types used by only 1-2 schemas (just embed)
- Tightly coupled types

## Architecture

```
Schema Registry Subjects:
├── com.bank.common.Address         (shared reference)
├── com.bank.common.Money           (shared reference)
├── com.bank.common.AuditInfo       (shared reference)
├── account-events-value            (references Address, Money)
├── transaction-events-value        (references Address, Money)
└── merchant-events-value           (references Address)
```

## Complete curl Workflow

> **Environment setup**: See [Schema Registration](../README.md#schema-registration-cicd) in the main README for Confluent Cloud and Platform authentication.

```bash
# Set environment (local Docker, Confluent Platform, or Confluent Cloud)
export SR_URL="http://localhost:8081"
# export SR_AUTH="$API_KEY:$API_SECRET"  # Add for Cloud/Platform
```

### Step 1: Define Shared Schemas

Create the shared schema files:

```bash
# Address.json - Shared address type
cat > /tmp/Address.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"Address\",\"namespace\":\"com.bank.common\",\"doc\":\"Shared address type used across multiple domains.\",\"fields\":[{\"name\":\"street1\",\"type\":\"string\",\"doc\":\"Primary street address\"},{\"name\":\"street2\",\"type\":[\"null\",\"string\"],\"default\":null,\"doc\":\"Secondary address line\"},{\"name\":\"city\",\"type\":\"string\",\"doc\":\"City name\"},{\"name\":\"state\",\"type\":\"string\",\"doc\":\"State/province code\"},{\"name\":\"postalCode\",\"type\":\"string\",\"doc\":\"Postal/ZIP code\"},{\"name\":\"country\",\"type\":\"string\",\"default\":\"US\",\"doc\":\"ISO 3166-1 alpha-2 country code\"}]}"
}
EOF

# Money.json - Shared monetary amount type
cat > /tmp/Money.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"Money\",\"namespace\":\"com.bank.common\",\"doc\":\"Shared money type for precise financial amounts.\",\"fields\":[{\"name\":\"amount\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":15,\"scale\":2},\"doc\":\"Amount as decimal\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"USD\",\"doc\":\"ISO 4217 currency code\"}]}"
}
EOF

# AuditInfo.json - Shared audit metadata
cat > /tmp/AuditInfo.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"AuditInfo\",\"namespace\":\"com.bank.common\",\"doc\":\"Audit trail information.\",\"fields\":[{\"name\":\"createdBy\",\"type\":\"string\",\"doc\":\"User who created the record\"},{\"name\":\"createdAt\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},\"doc\":\"Creation timestamp\"},{\"name\":\"modifiedBy\",\"type\":[\"null\",\"string\"],\"default\":null,\"doc\":\"Last modifier\"},{\"name\":\"modifiedAt\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}],\"default\":null,\"doc\":\"Last modification timestamp\"}]}"
}
EOF
```

### Step 2: Register Shared Schemas (References)

```bash
# Register Address (shared reference) - always use ?normalize=true
curl -s -X POST "$SR_URL/subjects/com.bank.common.Address/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/Address.json

# Register Money (shared reference)
curl -s -X POST "$SR_URL/subjects/com.bank.common.Money/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/Money.json

# Register AuditInfo (shared reference)
curl -s -X POST "$SR_URL/subjects/com.bank.common.AuditInfo/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/AuditInfo.json

# Verify all registered
curl -s "$SR_URL/subjects" ${SR_AUTH:+-u "$SR_AUTH"} | jq '.[] | select(startswith("com.bank.common"))'
```

### Step 3: Create Schema with References

```bash
# AccountCreatedEvent.json - References Address and Money
cat > /tmp/AccountCreatedEvent.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"AccountCreatedEvent\",\"namespace\":\"com.bank.events.account\",\"doc\":\"Event emitted when a bank account is created.\",\"fields\":[{\"name\":\"eventId\",\"type\":\"string\",\"doc\":\"Unique event identifier\"},{\"name\":\"timestamp\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},\"doc\":\"Event timestamp\"},{\"name\":\"accountId\",\"type\":\"string\",\"doc\":\"Account identifier\"},{\"name\":\"ownerName\",\"type\":\"string\",\"doc\":\"Account owner name\"},{\"name\":\"initialBalance\",\"type\":\"com.bank.common.Money\",\"doc\":\"Initial account balance\"},{\"name\":\"billingAddress\",\"type\":\"com.bank.common.Address\",\"doc\":\"Billing address\"},{\"name\":\"mailingAddress\",\"type\":[\"null\",\"com.bank.common.Address\"],\"default\":null,\"doc\":\"Optional mailing address\"}]}",
  "references": [
    {"name": "com.bank.common.Address", "subject": "com.bank.common.Address", "version": 1},
    {"name": "com.bank.common.Money", "subject": "com.bank.common.Money", "version": 1}
  ]
}
EOF
```

### Step 4: Register Schema with References

```bash
# Register AccountCreatedEvent with references
curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/AccountCreatedEvent.json

# Verify registration
curl -s "$SR_URL/subjects/account-events-value/versions/latest" ${SR_AUTH:+-u "$SR_AUTH"} | jq
```

### Step 5: Verify Reference Resolution

```bash
# Get schema with resolved references
curl -s "$SR_URL/subjects/account-events-value/versions/latest?fetchReferencedSchemas=true" \
  ${SR_AUTH:+-u "$SR_AUTH"} | jq

# List references for a schema
curl -s "$SR_URL/subjects/account-events-value/versions/1/referencedby" \
  ${SR_AUTH:+-u "$SR_AUTH"} | jq
```

## Evolving Referenced Schemas

When you need to evolve a shared schema:

### Safe Evolution (BACKWARD compatible)

```bash
# Add optional field to Address
cat > /tmp/Address-v2.json << 'EOF'
{
  "schema": "{\"type\":\"record\",\"name\":\"Address\",\"namespace\":\"com.bank.common\",\"fields\":[{\"name\":\"street1\",\"type\":\"string\"},{\"name\":\"street2\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"state\",\"type\":\"string\"},{\"name\":\"postalCode\",\"type\":\"string\"},{\"name\":\"country\",\"type\":\"string\",\"default\":\"US\"},{\"name\":\"county\",\"type\":[\"null\",\"string\"],\"default\":null}]}"
}
EOF

# Test compatibility first
curl -s -X POST "$SR_URL/compatibility/subjects/com.bank.common.Address/versions/latest?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/Address-v2.json | jq

# Register if compatible
curl -s -X POST "$SR_URL/subjects/com.bank.common.Address/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/Address-v2.json
```

### Update Schemas Using References

```bash
# Update AccountCreatedEvent to use Address v2
cat > /tmp/AccountCreatedEvent-v2.json << 'EOF'
{
  "schema": "{...same schema...}",
  "references": [
    {"name": "com.bank.common.Address", "subject": "com.bank.common.Address", "version": 2},
    {"name": "com.bank.common.Money", "subject": "com.bank.common.Money", "version": 1}
  ]
}
EOF

curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d @/tmp/AccountCreatedEvent-v2.json
```

## Java Client Configuration

When using schemas with references, no special configuration is needed:

```java
Properties props = new Properties();
props.put("schema.registry.url", schemaRegistryUrl);
props.put("auto.register.schemas", false);  // Schemas registered via curl
props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());

// Consumer settings
props.put("specific.avro.reader", true);
props.put("use.latest.version", true);  // With BACKWARD compatibility

// The KafkaAvroSerializer/Deserializer automatically resolves references
// from Schema Registry when serializing/deserializing messages
```

## Best Practices

1. **Reference schemas have their own subjects** - `com.bank.common.Address`
2. **Topic schemas use TopicNameStrategy** - `account-events-value`
3. **Pin reference versions** - Don't use `latest` in references
4. **Register references first** - Before schemas that use them
5. **Test compatibility** - Before registering any new version
6. **Update atomically** - When evolving referenced schemas

## Reference Patterns

### Pattern A: Composition (Recommended)

```
AccountCreatedEvent
├── eventId: string
├── billingAddress: com.bank.common.Address (reference)
└── initialBalance: com.bank.common.Money (reference)
```

### Pattern B: Nested References

```
TransactionEvent
├── eventId: string
├── account: com.bank.common.AccountSummary
│   └── address: com.bank.common.Address (nested reference)
└── amount: com.bank.common.Money
```

## Common Issues

### Issue: "Reference not found"

```bash
# Check if reference exists
curl -s "$SR_URL/subjects/com.bank.common.Address/versions" ${SR_AUTH:+-u "$SR_AUTH"} | jq

# If empty, register the reference first
```

### Issue: "Incompatible reference version"

```bash
# Check current reference version
curl -s "$SR_URL/subjects/com.bank.common.Address/versions/latest" ${SR_AUTH:+-u "$SR_AUTH"} | jq '.version'

# Update your schema's references array to use the correct version
```

## Next Chapter

[Chapter 6: Client Configuration](../chapter-06-client-config/README.md) - Deep dive into all Schema Registry client properties.
