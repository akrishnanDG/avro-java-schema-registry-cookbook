# Chapter 3: Avro Type System and Compatibility Deep Dive

This chapter provides comprehensive coverage of all Avro types and how each compatibility mode affects schema evolution. Includes 20+ test scenarios demonstrating real-world evolution rules.

## Avro Type System

### Primitive Types

| Type | Size | Banking Example | Evolution Notes |
|------|------|-----------------|-----------------|
| `null` | 0 bytes | Optional fields | Always used in unions |
| `boolean` | 1 byte | `isActive`, `isFraud` | Cannot change to other primitives |
| `int` | 1-5 bytes | `accountNumber` | Promotes to long, float, double |
| `long` | 1-10 bytes | `balanceCents`, `timestamp` | Promotes to float, double |
| `float` | 4 bytes | `interestRate` | Promotes to double |
| `double` | 8 bytes | `preciseAmount` | No promotion available |
| `bytes` | variable | `encryptedData` | Not interchangeable with string |
| `string` | variable | `accountId`, `name` | Not interchangeable with bytes |

### Complex Types

| Type | Banking Example | Evolution Rules |
|------|-----------------|-----------------|
| `record` | `Account`, `Transaction` | Add fields with defaults |
| `enum` | `AccountStatus`, `TxnType` | Add/remove with defaults |
| `array` | `transactions[]` | Item type must be compatible |
| `map` | `metadata<string,string>` | Value type must be compatible |
| `union` | `["null", "Account"]` | Order matters, add at end |
| `fixed` | `uuid` (16 bytes) | Size is immutable |

### Logical Types

| Logical Type | Underlying | Banking Example |
|--------------|------------|-----------------|
| `decimal` | bytes/fixed | `amount` (precision=10, scale=2) |
| `uuid` | string | `transactionId` |
| `date` | int | `accountOpenDate` |
| `time-millis` | int | `transactionTime` |
| `timestamp-millis` | long | `createdAt` |
| `duration` | fixed(12) | `holdDuration` |

## Compatibility Modes

### Choosing the Right Mode

**Start with `BACKWARD`** (Confluent's default). It handles 90% of real-world schema changes.

**Why BACKWARD is the default:**
- New consumers can always read old messages (the most common requirement)
- When you deploy a new consumer version, it must process the existing backlog
- Topics often retain data for days/weeks — consumers must handle all of it
- Add fields with defaults, and everything just works

```
Most schema changes are: "Add a new optional field"
BACKWARD handles this perfectly with zero coordination overhead.
```

| Situation | Recommended Mode | Why |
|-----------|------------------|-----|
| Single team owns producer + consumers | **BACKWARD** | Simple, flexible, easy to reason about |
| Multiple teams consume, can coordinate deploys | **BACKWARD** | Still the simplest choice |
| Multiple teams consume, CAN'T coordinate deploys | **FULL** | Both deploy orders are safe |
| Long retention (>7 days) or replay historical data | Add **_TRANSITIVE** | Must work with ALL old versions |
| Development / experimentation | **NONE** | Fast iteration, no safety |

**Common mistake**: Starting with FULL_TRANSITIVE "to be safe." This is overly restrictive and makes legitimate changes difficult. You can always tighten compatibility later—loosening it is the hard part.

### Summary Matrix

| Mode | Checks Against | Deploy Order | Flexibility | Recommendation |
|------|----------------|--------------|-------------|----------------|
| NONE | Nothing | Any | Maximum | Dev only |
| **BACKWARD** | Latest | Consumers first | High | **Default choice** |
| FORWARD | Latest | Producers first | High | Rare use cases |
| FULL | Latest | Any | Medium | Multi-team topics |
| BACKWARD_TRANSITIVE | All versions | Consumers first | Medium | Long retention |
| FORWARD_TRANSITIVE | All versions | Producers first | Medium | Rare |
| FULL_TRANSITIVE | All versions | Any | Low | Long retention + multi-team |

### BACKWARD Compatibility

New consumers can read old producer data.

**Allowed changes:**
- ✓ Add field WITH default
- ✓ Remove any field (consumer ignores it)
- ✓ Widen numeric types (int→long reader)

**Not allowed:**
- ✗ Add required field (no default)
- ✗ Remove enum symbols

### FORWARD Compatibility

Old consumers can read new producer data.

**Allowed changes:**
- ✓ Add any field (old consumer ignores)
- ✓ Remove field WITH default
- ✓ Add enum symbols (with default)

**Not allowed:**
- ✗ Remove required field
- ✗ Widen numeric types (int→long writer)

### FULL Compatibility

Both directions work.

**Only safe changes:**
- ✓ Add optional field WITH default
- ✓ Remove optional field (that had default)

## Running the Tests

```bash
# All compatibility tests (20+ scenarios)
mvn test

# Specific test classes
mvn test -Dtest=BackwardCompatibilityTest
mvn test -Dtest=ForwardCompatibilityTest
mvn test -Dtest=FullCompatibilityTest
mvn test -Dtest=TransitiveCompatibilityTest
mvn test -Dtest=AvroTypeEvolutionTest
```

## Test Scenarios Included

### Record Field Evolution (8 tests)
1. Adding optional field with default (BACKWARD ✓)
2. Adding required field without default (BACKWARD ✗)
3. Removing any field (BACKWARD ✓)
4. Adding nullable field (BACKWARD ✓)
5. Adding any field (FORWARD ✓)
6. Removing field with default (FORWARD ✓)
7. Removing required field (FORWARD ✗)
8. Only optional fields (FULL ✓)

### Enum Evolution (4 tests)
9. Adding enum symbol (BACKWARD ?)
10. Removing enum symbol (BACKWARD ✗)
11. Adding enum symbol (FORWARD ✓)
12. Removing enum symbol (FORWARD ✓)

### Type Promotions (6 tests)
13. int→long promotion (BACKWARD ✓)
14. float→double promotion (BACKWARD ✓)
15. long→int narrowing (BACKWARD ✗)
16. string↔bytes (NEVER ✗)
17. bytes↔fixed (NEVER ✗)
18. fixed size change (NEVER ✗)

### Union Evolution (3 tests)
19. Adding type to union
20. Removing type from union
21. Union ordering rules

### Transitive Mode Tests (3 tests)
22. Multi-version chain (v1→v2→v3)
23. Breaking transitive compatibility
24. When to use transitive modes

## Deployment Order Rules

```
BACKWARD mode:
  1. Deploy CONSUMERS first (with new schema)
  2. Deploy PRODUCERS second
  Reason: Consumers must read old messages during rollout

FORWARD mode:
  1. Deploy PRODUCERS first (with new schema)
  2. Deploy CONSUMERS second
  Reason: Producers send new format, old consumers must handle it

FULL mode:
  → Deploy in ANY order - both directions are safe
  Safest for blue-green deployments
```

## Project Structure

```
chapter-03-compatibility/
├── src/main/avro/
│   └── com/bank/ch03/
│       ├── Account.avsc            # Base schema for evolution
│       └── AllTypes.avsc           # All Avro types demo
└── src/test/java/
    └── com/bank/ch03/
        ├── BackwardCompatibilityTest.java    # BACKWARD mode tests
        ├── ForwardCompatibilityTest.java     # FORWARD mode tests
        ├── FullCompatibilityTest.java        # FULL mode tests
        ├── TransitiveCompatibilityTest.java  # TRANSITIVE mode tests
        └── AvroTypeEvolutionTest.java        # Type-specific tests
```

## Best Practices

1. **Start with BACKWARD** (the default) — it's flexible and handles most changes
2. **Upgrade to FULL** only when multiple teams consume your topic and can't coordinate
3. **Add _TRANSITIVE** only for topics with long retention or replay requirements
4. **Always add defaults** to new fields — this keeps options open
5. **Use UNKNOWN as first enum symbol** for forward compatibility
6. **Test compatibility in CI/CD** before registration reaches production
7. **You can tighten later** — going BACKWARD → FULL is easy; loosening is hard

## Next Chapter

[Chapter 4: Subject Naming Strategies](../chapter-04-naming-strategies/README.md) - Learn why TopicNameStrategy is the only recommended approach and how to handle multi-event scenarios.
