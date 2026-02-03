# Chapter 6: Client Configuration Masterclass

Comprehensive coverage of all Schema Registry client properties with production best practices.

## Critical Production Properties

```java
// REQUIRED for production
props.put("auto.register.schemas", false);        // Register via CI/CD
props.put("specific.avro.reader", true);          // Type-safe deserialization
props.put("value.subject.name.strategy", TopicNameStrategy.class.getName());

// RECOMMENDED
props.put("use.latest.version", true);            // With BACKWARD compatibility (consumers)
props.put("max.retries", 3);                      // Resilience
```

## Property Reference

### Connection
| Property | Description | Example |
|----------|-------------|---------|
| `schema.registry.url` | SR URL(s) | `http://localhost:8081` |

### Authentication
| Property | Description | When to Use |
|----------|-------------|-------------|
| `basic.auth.credentials.source` | Credential source | Confluent Cloud |
| `basic.auth.user.info` | API key:secret | Confluent Cloud |
| `bearer.auth.credentials.source` | OAuth source | CP with RBAC |
| `bearer.auth.token` | OAuth token | CP with RBAC |
| `schema.registry.ssl.*` | SSL/mTLS settings | mTLS auth |

### Schema Registration
| Property | Default | Production |
|----------|---------|------------|
| `auto.register.schemas` | `true` | **`false`** |
| `use.schema.id` | (none) | For version pinning |

> **Note:** `normalize.schemas` is only relevant when registering schemas programmatically. Since we recommend registering via CI/CD (curl), this setting is not needed in application code.

### Subject Naming
| Property | Default | Production |
|----------|---------|------------|
| `value.subject.name.strategy` | TopicNameStrategy | TopicNameStrategy |
| `key.subject.name.strategy` | TopicNameStrategy | TopicNameStrategy |

### Deserialization
| Property | Default | Production |
|----------|---------|------------|
| `specific.avro.reader` | `false` | **`true`** |
| `use.latest.version` | `false` | See below |
| `schema.cache.capacity` | `1000` | `1000`+ |

### Resilience
| Property | Default | Production |
|----------|---------|------------|
| `max.retries` | `0` | `3`+ |
| `retries.wait.ms` | `1000` | `1000` |

## Understanding `use.latest.version`

This setting is often misunderstood. Both values are valid — the right choice depends on your use case.

### What It Controls

| Setting | Consumer's Reader Schema | Behavior |
|---------|-------------------------|----------|
| `false` | Writer's schema (from message) | Consumer sees data exactly as written |
| `true` | Latest schema from Registry | Avro projects old data into new schema |

### When to Use `true` (Recommended for most apps)

```java
props.put("use.latest.version", true);
props.put("specific.avro.reader", true);
```

**Requirements:**
- Subject has BACKWARD compatibility (Confluent's default)
- All new fields have default values

**Benefits:**
- Consumer code only handles ONE schema version
- Old messages automatically get defaults for new fields
- Generated classes (SpecificRecord) always match
- This is how Avro schema evolution is designed to work

**Example:**
```
v1: { accountId, balance }
v3: { accountId, balance, email (default: null), status (default: ACTIVE) }

Reading v1 message with use.latest.version=true:
  accountId: "ACC001"   (from message)
  balance: 10000        (from message)
  email: null           (default applied)
  status: ACTIVE        (default applied)
```

### When to Use `false`

```java
props.put("use.latest.version", false);  // Default
```

**Use Cases:**
- Debugging / inspecting exact data as written
- Consumer code handles multiple schema versions
- Using GenericRecord
- You're not sure (safe default)

### The Common Mistake

People think `use.latest.version=true` is dangerous because they've seen this failure:

```
v3: { accountId, balance, email }
v4: { accountId, balance, email, fraudScore }  ← NO DEFAULT!

Consumer reads v3 message with v4 schema → 💥 FAILURE
```

**This is NOT a `use.latest.version` problem.**  
**This is a BACKWARD-incompatibility problem** (missing default on new field).

With proper BACKWARD compatibility:
```
v4: { accountId, balance, email, fraudScore (default: 0.0) }
→ Old v3 messages get fraudScore=0.0 automatically
→ No failure!
```

## Production Checklist

**REQUIRED:**
- [ ] `auto.register.schemas = false`
- [ ] `specific.avro.reader = true` (consumers)
- [ ] `value.subject.name.strategy = TopicNameStrategy`
- [ ] Proper authentication configured
- [ ] BACKWARD compatibility on subjects

**RECOMMENDED:**
- [ ] `use.latest.version = true` (with BACKWARD compatibility)
- [ ] `max.retries = 3+`

**NEVER:**
- [ ] `auto.register.schemas = true` in production
- [ ] `RecordNameStrategy` (use TopicNameStrategy)
- [ ] Add fields without defaults (breaks BACKWARD compatibility)

## Next Chapter

[Chapter 7: Data Contracts](../chapter-07-data-contracts/README.md) - Quality rules, transformations, and migrations with 33+ validation patterns.
