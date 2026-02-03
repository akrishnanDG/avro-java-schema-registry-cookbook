# Chapter 4: Subject Naming Strategies

This chapter explains why **TopicNameStrategy is the ONLY recommended approach** for production systems and provides solutions for multi-event scenarios.

## The Hard Rule

> **Always use TopicNameStrategy.** Period.

```java
props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());
props.put("key.subject.name.strategy", TopicNameStrategy.class.getName());
```

## Subject Naming Comparison

| Strategy | Subject Name | Example |
|----------|--------------|---------|
| **TopicNameStrategy** | `{topic}-key`, `{topic}-value` | `payments-value` |
| RecordNameStrategy | `{namespace}.{name}` | `com.bank.PaymentEvent` |
| TopicRecordNameStrategy | `{topic}-{namespace}.{name}` | `payments-com.bank.PaymentEvent` |

## Why TopicNameStrategy is Superior

| Aspect | TopicNameStrategy | RecordNameStrategy |
|--------|-------------------|-------------------|
| **Discoverability** | `topic → subject` (trivial) | Must search code/messages |
| **Ownership** | Topic owner owns schema | Global (nobody owns it) |
| **Evolution** | Per-topic, independent | Global (affects all topics) |
| **Governance** | Clear boundaries | Hidden coupling |
| **Tooling** | Works with all tools | Requires custom tooling |

### Problems with RecordNameStrategy

1. **Global Schema Coupling**: Same record on different topics shares one schema version
2. **Hidden Dependencies**: Can't tell which topics are affected by schema changes
3. **Discovery Nightmare**: "What schema does this topic use?" requires code inspection
4. **Evolution Risk**: Changing schema affects ALL topics using that record type

## Multi-Event Type Solutions

When you need multiple event types and want ordering guarantees:

### Option A: Separate Topics (RECOMMENDED)

```
account-created-events  → AccountCreatedEvent
account-updated-events  → AccountUpdatedEvent  
account-closed-events   → AccountClosedEvent
```

**Benefits:**
- Clear ownership per topic
- Independent schema evolution
- Easy consumer filtering
- Simple metrics per event type

**When to use:**
- Different services consume different events
- Events evolve at different rates
- Cross-event ordering is not critical

### Option B: Union Type

```avro
{
  "type": "record",
  "name": "AccountEventEnvelope",
  "fields": [
    {"name": "eventId", "type": "string"},
    {"name": "event", "type": [
      "AccountCreatedEvent",
      "AccountUpdatedEvent",
      "AccountClosedEvent"
    ]}
  ]
}
```

**Benefits:**
- Single topic with ordering
- Still uses TopicNameStrategy

**When to use:**
- Strict ordering between event types
- Events always consumed together
- Limited number of types (< 5)

### Option C: Envelope Pattern

```avro
{
  "type": "record",
  "name": "EventEnvelope",
  "fields": [
    {"name": "eventType", "type": "string"},
    {"name": "payload", "type": "bytes"}
  ]
}
```

**When to use:**
- Many event types (10+)
- Need routing without deserialization
- Complex event infrastructure exists

## Configuration

```java
Properties props = new Properties();

// REQUIRED: Use TopicNameStrategy (explicitly set)
props.put("value.subject.name.strategy", 
    io.confluent.kafka.serializers.subject.TopicNameStrategy.class.getName());
props.put("key.subject.name.strategy", 
    io.confluent.kafka.serializers.subject.TopicNameStrategy.class.getName());

// Production settings (always use these)
props.put("auto.register.schemas", false);
```

## Project Structure

```
chapter-04-naming-strategies/
├── src/main/avro/
│   └── com/bank/ch04/
│       ├── AccountCreatedEvent.avsc
│       └── AccountUpdatedEvent.avsc
└── src/main/java/
    └── com/bank/ch04/
        └── TopicNameStrategyDemo.java   # Working producer demo
```

## Running the Demo

### Step 1: Register Schemas via curl

> **Environment setup**: See [Schema Registration](../README.md#schema-registration-cicd) in the main README.

```bash
export SR_URL="http://localhost:8081"
export SR_AUTH=""  # Add "API_KEY:API_SECRET" for Cloud/Platform

# Register AccountCreatedEvent
curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  ${SR_AUTH:+-u "$SR_AUTH"} \
  -d '{"schema": "{\"type\":\"record\",\"name\":\"AccountCreatedEvent\",\"namespace\":\"com.bank.ch04\",\"fields\":[{\"name\":\"eventId\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}},{\"name\":\"accountId\",\"type\":\"string\"},{\"name\":\"ownerName\",\"type\":\"string\"},{\"name\":\"initialBalance\",\"type\":\"long\",\"default\":0}]}"}'

# Verify subject naming (TopicNameStrategy = topic-value)
curl -s "$SR_URL/subjects" ${SR_AUTH:+-u "$SR_AUTH"} | jq
```

### Step 2: Run Demo

```bash
mvn exec:java -Dexec.mainClass="com.bank.ch04.TopicNameStrategyDemo"
```

## Decision Matrix

| Scenario | Recommendation |
|----------|----------------|
| Single event type per topic | TopicNameStrategy + single schema |
| Multiple events, different consumers | Separate topics |
| Multiple events, strict ordering | Union type |
| Multiple events, routing needed | Envelope pattern |
| Shared domain objects | Schema references (Chapter 5) |

## Key Takeaways

1. **TopicNameStrategy is non-negotiable** for production
2. **Separate topics** is the default for multi-event scenarios
3. **Union types** only when ordering is critical
4. **Never use RecordNameStrategy** unless you understand the coupling it creates

## Next Chapter

[Chapter 5: Schema References](../chapter-05-schema-references/README.md) - Learn how to share common schemas (Address, Money) across multiple topics while maintaining TopicNameStrategy.
