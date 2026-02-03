# Avro Java Schema Registry Cookbook

**A production-grade guide to building reliable event-driven systems with Confluent Schema Registry**

This cookbook provides battle-tested patterns, working code examples, and deep technical guidance for teams building Kafka applications with Avro schemas. Every chapter addresses real challenges encountered in production systems processing millions of events daily.

---

## Why This Cookbook?

Schema evolution is one of the most challenging aspects of event-driven architecture. A single incompatible change can break consumers, corrupt data, or cause silent failures that surface weeks later.

This cookbook teaches you to:
- **Prevent breaking changes** before they reach production
- **Design schemas** that evolve gracefully over years
- **Configure clients** correctly (most teams get this wrong)
- **Implement data contracts** that enforce quality at the source
- **Deploy safely** with version pinning and blue-green strategies

---

## Prerequisites

| Requirement | Version |
|-------------|---------|
| Java | 17+ (tested with 21) |
| Maven | 3.8+ |
| Docker | 20.10+ |

---

## Quick Start

```bash
# Clone and build
git clone https://github.com/akrishnanDG/avro-java-schema-registry-cookbook.git
cd avro-java-schema-registry-cookbook
mvn clean install -DskipTests

# Start local Kafka + Schema Registry
cd docker && docker compose up -d

# Run the compatibility test suite (47 tests)
cd ../chapter-03-compatibility && mvn test

# Explore data contract patterns
cd ../chapter-07-data-contracts
mvn exec:java -Dexec.mainClass="com.bank.ch07.QualityRulesLibrary" -q
```

> **Java 21 Users**: Add `MAVEN_OPTS="-Djava.security.manager=allow"` before Maven commands when connecting to Confluent Cloud.

---

## Cookbook Chapters

### Part I: Foundations

| Chapter | Description |
|---------|-------------|
| [**01 — Why Schemas Matter**](chapter-01-why-schemas/) | Demonstrates what breaks when you don't use schemas. See consumers fail when producers add fields. Understand the 5-byte message prefix. |
| [**02 — Java Application Setup**](chapter-02-java-setup/) | Configure SerDes correctly. Understand GenericRecord vs SpecificRecord. Learn schema normalization. Connect to Confluent Cloud and Platform. |
| [**03 — Compatibility Deep Dive**](chapter-03-compatibility/) | 47 executable tests covering every Avro type against every compatibility mode. Know exactly what changes are safe. |

### Part II: Architecture Patterns

| Chapter | Description |
|---------|-------------|
| [**04 — Subject Naming Strategies**](chapter-04-naming-strategies/) | Why TopicNameStrategy should be your only choice. How to handle multiple event types on a single topic without RecordNameStrategy. |
| [**05 — Schema References**](chapter-05-schema-references/) | Share common types (Address, Money, AuditInfo) across schemas. Build a reusable schema library for your organization. |
| [**06 — Client Configuration**](chapter-06-client-config/) | Complete reference for all client properties. Understand why `use.latest.version=true` is dangerous. |

### Part III: Production Readiness

| Chapter | Description |
|---------|-------------|
| [**07 — Data Contracts**](chapter-07-data-contracts/) | 33 validation patterns using CEL. Custom Java rule executors. Field-level encryption. Global metadata and rules. |
| [**08 — Production Operations**](chapter-08-production/) | CI/CD schema registration. Version pinning for blue-green deployments. Resilient clients with graceful degradation. |
| [**09 — Schema Design Best Practices**](chapter-09-best-practices/) | Naming conventions. Documentation standards. Default value strategies. Folder organization. |

---

## Production Configuration

These settings are **non-negotiable** for production systems:

```java
// ═══════════════════════════════════════════════════════════
// PRODUCER CONFIGURATION
// ═══════════════════════════════════════════════════════════

// Connection
props.put("schema.registry.url", schemaRegistryUrl);

// CRITICAL: Never auto-register from application code
props.put("auto.register.schemas", false);

// ALWAYS: Predictable subject naming
props.put("value.subject.name.strategy", 
    "io.confluent.kafka.serializers.subject.TopicNameStrategy");


// ═══════════════════════════════════════════════════════════
// CONSUMER CONFIGURATION
// ═══════════════════════════════════════════════════════════

// Type-safe deserialization with generated classes
props.put("specific.avro.reader", true);

// Schema resolution strategy (see explanation below)
props.put("use.latest.version", true);  // With BACKWARD compatibility
```

### Why These Settings?

| Setting | Default | Production | Reason |
|---------|---------|------------|--------|
| `auto.register.schemas` | `true` | `false` | Schema changes should go through CI/CD review |
| `specific.avro.reader` | `false` | `true` | Compile-time type safety prevents runtime errors |

### Understanding `use.latest.version`

This setting controls which schema the **consumer** uses to deserialize messages:

| Setting | Reader Schema | Use Case |
|---------|---------------|----------|
| `false` | Writer's schema (from message ID) | Debugging, exact data inspection |
| `true` | Latest schema from Registry | **Production with BACKWARD compatibility** |

**Why `true` with BACKWARD compatibility?**

```
Topic has messages written with v1, v2, v3 schemas
Consumer code expects v3 schema shape

With use.latest.version=true:
  → Avro uses v3 (latest) as reader schema for ALL messages
  → v1/v2 messages get default values for new v3 fields
  → Consumer code only handles ONE schema version ✓

With use.latest.version=false:
  → Consumer gets v1 shape for v1 messages, v2 for v2, etc.
  → Consumer code must handle ALL historical schema shapes ✗
```

**Requirements for `use.latest.version=true`:**
- Compatibility mode must be BACKWARD (or FULL)
- All added fields must have defaults
- Consumer code expects the latest schema version

---

## Schema Registration (CI/CD)

**All schema registration should happen via curl in your CI/CD pipeline, not from Java code.**

### Environment Setup

```bash
# ═══════════════════════════════════════════════════════════════════
# OPTION 1: Local Docker (chapter demos)
# ═══════════════════════════════════════════════════════════════════
export SR_URL="http://localhost:8081"
export SR_AUTH=""  # No auth needed

# ═══════════════════════════════════════════════════════════════════
# OPTION 2: Confluent Platform (self-managed)
# ═══════════════════════════════════════════════════════════════════
export SR_URL="https://schema-registry.your-company.com"
export SR_AUTH="$SR_API_KEY:$SR_API_SECRET"  # If using basic auth
# OR for mTLS, add --cert and --key flags to curl

# ═══════════════════════════════════════════════════════════════════
# OPTION 3: Confluent Cloud
# ═══════════════════════════════════════════════════════════════════
export SR_URL="https://psrc-xxxxx.region.aws.confluent.cloud"
export SR_AUTH="$SR_API_KEY:$SR_API_SECRET"
```

### File Organization

Keep schemas and rules in separate files:

```
schemas/
├── com/bank/events/
│   ├── AccountCreated.avsc       # Schema definition
│   ├── AccountCreated.rules.json # Rules and metadata (optional)
│   └── AccountUpdated.avsc
```

### Register a Schema (Basic)

```bash
# The schema file (schemas/com/bank/events/Account.avsc)
cat schemas/com/bank/events/Account.avsc
# {"type":"record","name":"Account","namespace":"com.bank.events",...}

# Convert .avsc to registration payload and register with normalization
jq -Rs '{schema: .}' schemas/com/bank/events/Account.avsc | \
  curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @- | jq '.id'
```

### Register Schema with Rules and Metadata

```bash
# Schema file: Account.avsc
# Rules file: Account.rules.json (contains ruleSet and metadata)

# Combine schema + rules into registration payload
jq -s '{ schema: .[0] | @json, ruleSet: .[1].ruleSet, metadata: .[1].metadata }' \
  schemas/Account.avsc schemas/Account.rules.json | \
  curl -s -X POST "$SR_URL/subjects/account-events-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @- | jq '.id'
```

### Test Compatibility (CI/CD Gate)

```bash
# Always test before registering - fail the build if incompatible
jq -Rs '{schema: .}' schemas/Account.avsc | \
  curl -s -X POST "$SR_URL/compatibility/subjects/account-events-value/versions/latest?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @- | jq -e '.is_compatible == true' || exit 1
```

> **Important**: Always use `?normalize=true` in curl commands. This ensures schemas with different formatting but same structure receive the same ID.

---

## Compatibility Mode Reference

**Start with `BACKWARD`** (Confluent's default). It handles 90% of schema changes.

**Why BACKWARD?** New consumers must read old messages. When you deploy a consumer, it processes the existing backlog — which was written with older schemas. BACKWARD guarantees this always works.

| Mode | When to Use | Trade-off |
|------|-------------|-----------|
| **BACKWARD** | Single team, or can coordinate deploys | Most flexible (default) |
| **FULL** | Multiple teams, can't coordinate deploys | Add/remove both need defaults |
| **_TRANSITIVE** | Retention >7 days or replay old data | Checks ALL versions, not just latest |

### What Each Mode Allows

| Mode | Add Field | Remove Field | Deploy Order |
|------|-----------|--------------|--------------|
| BACKWARD | ✅ with default | ✅ any | Consumers first |
| FORWARD | ✅ any | ✅ with default | Producers first |
| FULL | ✅ with default | ✅ with default | Any order |

> **Don't over-engineer**: Starting with FULL_TRANSITIVE "to be safe" is a common mistake. It's overly restrictive and makes legitimate changes difficult. You can always tighten compatibility later.

---

## Project Structure

```
sr-avro-java-cookbook/
│
├── common/                           # Shared utilities
│   ├── src/main/avro/               # Reusable schema types
│   │   └── com/bank/common/
│   │       ├── Address.avsc
│   │       ├── Money.avsc
│   │       └── AuditInfo.avsc
│   └── src/main/java/
│       └── com/bank/common/
│           ├── serdes/              # Production-ready SerDes factory
│           ├── config/              # Auth helpers for Cloud/Platform
│           └── util/                # Schema loading utilities
│
├── chapter-01-why-schemas/          # Breaking change demonstrations
├── chapter-02-java-setup/           # SerDes and client configuration
├── chapter-03-compatibility/        # Comprehensive compatibility tests
├── chapter-04-naming-strategies/    # Subject naming patterns
├── chapter-05-schema-references/    # Shared schema architecture
├── chapter-06-client-config/        # All client properties reference
├── chapter-07-data-contracts/       # Validation rules and encryption
├── chapter-08-production/           # CI/CD and deployment patterns
├── chapter-09-best-practices/       # Schema design guidelines
│
├── integration-tests/               # End-to-end tests with Testcontainers
└── docker/                          # Local development environment
```

---

## CI/CD Integration

Register schemas via REST API in your deployment pipeline — **never from application code**:

```bash
# Step 1: Test compatibility (PR checks / pre-deploy)
curl -X POST "$SR_URL/compatibility/subjects/my-topic-value/versions/latest?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -u "$SR_API_KEY:$SR_API_SECRET" \
  -d @src/main/avro/Account.json

# Step 2: Register schema (deploy) - always use ?normalize=true
curl -X POST "$SR_URL/subjects/my-topic-value/versions?normalize=true" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -u "$SR_API_KEY:$SR_API_SECRET" \
  -d @src/main/avro/Account.json
```

See [Chapter 8](chapter-08-production/) for complete GitHub Actions examples.

---

## Local Development

```bash
# Start environment
cd docker && docker compose up -d

# Verify services
curl http://localhost:8081/subjects  # Schema Registry
```

| Service | URL |
|---------|-----|
| Kafka Bootstrap | `localhost:9092` |
| Schema Registry | `http://localhost:8081` |
| Schema Registry UI | `http://localhost:8080` |

---

## Running with Confluent Cloud

All examples support Confluent Cloud. Set these environment variables:

```bash
export KAFKA_BOOTSTRAP="pkc-xxxxx.region.aws.confluent.cloud:9092"
export KAFKA_API_KEY="your-kafka-api-key"
export KAFKA_API_SECRET="your-kafka-api-secret"
export SR_URL="https://psrc-xxxxx.region.aws.confluent.cloud"
export SR_API_KEY="your-sr-api-key"
export SR_API_SECRET="your-sr-api-secret"
```

Then run:

```bash
cd chapter-02-java-setup
MAVEN_OPTS="-Djava.security.manager=allow" \
mvn exec:java -Dexec.mainClass="com.bank.ch02.ConfluentCloudTest" -q
```

---

## Further Reading

- [Confluent Schema Registry Documentation](https://docs.confluent.io/platform/current/schema-registry/)
- [Apache Avro Specification](https://avro.apache.org/docs/current/spec.html)
- [Data Contracts in Confluent Cloud](https://docs.confluent.io/cloud/current/sr/fundamentals/data-contracts.html)

---

## License

Apache 2.0

