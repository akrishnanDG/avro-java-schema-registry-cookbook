# Chapter 9: Schema Design Best Practices

This chapter covers essential schema design practices: documentation, defaults, naming conventions, and folder organization.

## The Gold Standard Schema

See [`GoldStandardSchema.avsc`](src/main/avro/com/bank/ch09/GoldStandardSchema.avsc) for a complete example demonstrating all best practices.

## 1. Documentation Best Practices

**ALWAYS document:**
- Record: Purpose, consumers, ownership
- Field: Meaning, format, constraints, examples
- Enum: When each value is used

### Good Record Documentation

```avro
{
  "type": "record",
  "name": "TransactionEvent",
  "doc": "Financial transaction event emitted when processed. Consumers: fraud-detection, analytics, notifications."
}
```

### Good Field Documentation

```avro
{
  "name": "amount",
  "doc": "Transaction amount with 2 decimal places. Positive for credits, negative for debits. Range: -999999.99 to 999999.99"
}
```

## 2. Default Value Best Practices

**ALWAYS add defaults to enable backward compatibility:**

| Type | Default Pattern |
|------|-----------------|
| string | `"default": ""` |
| int/long | `"default": 0` |
| boolean | `"default": false` |
| nullable | `["null", "string"], "default": null` |
| array | `"default": []` |
| map | `"default": {}` |
| enum | `"default": "UNKNOWN"` |

**Exception:** Required business fields (accountId, transactionId) should NOT have defaults.

## 3. Naming Conventions

| Element | Convention | Example |
|---------|------------|---------|
| Namespace | `com.company.domain.version` | `com.bank.events.transactions.v1` |
| Record | PascalCase noun | `TransactionEvent` |
| Field | camelCase | `accountId`, `createdAt` |
| Enum name | PascalCase | `TransactionType` |
| Enum values | UPPER_SNAKE_CASE | `DEPOSIT`, `WITHDRAWAL` |
| Topic | kebab-case | `transaction-events` |

## 4. Folder Structure

```
src/main/avro/
├── com/
│   └── bank/
│       ├── common/                    # Shared types
│       │   ├── Address.avsc
│       │   ├── Money.avsc
│       │   └── AuditInfo.avsc
│       ├── events/                    # Event schemas
│       │   ├── transactions/
│       │   │   └── v1/
│       │   │       └── TransactionEvent.avsc
│       │   └── accounts/
│       │       └── v1/
│       │           └── AccountCreatedEvent.avsc
│       └── entities/                  # Entity schemas
│           └── accounts/
│               └── v1/
│                   └── Account.avsc
```

## 5. Enum Best Practices

**ALWAYS include UNKNOWN as FIRST symbol:**

```avro
{
  "type": "enum",
  "name": "TransactionStatus",
  "symbols": ["UNKNOWN", "PENDING", "COMPLETED", "FAILED"],
  "default": "UNKNOWN"
}
```

**Why UNKNOWN first?**
- Forward compatibility: New values map to UNKNOWN
- Safe defaults: Unset fields get UNKNOWN
- Explicit handling: Forces consumers to handle unknown cases

## 6. Compatibility Mode Selection

**Start with BACKWARD** (Confluent's default).

**Why BACKWARD?** New consumers must read old messages. When you deploy a consumer, it processes the existing backlog written with older schemas. BACKWARD guarantees this always works.

| Situation | Recommended Mode |
|-----------|------------------|
| Single team owns producer + consumers | BACKWARD |
| Multiple teams, can coordinate deploys | BACKWARD |
| Multiple teams, CAN'T coordinate | FULL |
| Long retention (>7 days) or replay | Add _TRANSITIVE |

> **Don't over-engineer**: FULL_TRANSITIVE is rarely needed. It's overly restrictive and makes legitimate changes difficult. You can always tighten compatibility later—loosening it is hard.

## 7. Versioning Strategy

| Change Type | Action |
|-------------|--------|
| Minor (backward compatible) | Increment eventVersion: "1.0" → "1.1" |
| Major (breaking) | New namespace: v1 → v2 |

Include version field:

```avro
{"name": "eventVersion", "type": "string", "default": "1.0"}
```

## New Schema Checklist

- [ ] Meaningful doc on record
- [ ] doc on every field
- [ ] Defaults on all optional fields
- [ ] UNKNOWN first in enums
- [ ] Logical types for dates/decimals
- [ ] Proper namespace (`com.company.domain.version`)
- [ ] PascalCase record, camelCase fields
- [ ] Version field included
- [ ] Folder matches namespace

## Next Steps

Return to the [Main README](../README.md) for a complete overview of the cookbook and navigation to all chapters.
