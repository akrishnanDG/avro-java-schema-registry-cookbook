# Chapter 7: Data Contracts - Quality, Transformation, Migration, and Encryption Rules

Comprehensive implementation of Confluent Data Contracts with 33+ validation patterns, encryption rules, custom rule executors, global metadata/rules, and migration helpers.

## Quick Start: Create Your First Data Contract

This example creates a complete data contract with schema, rules, and metadata.

### Step 1: Set Environment

```bash
# See main README for Confluent Cloud/Platform setup
export SR_URL="http://localhost:8081"
export SR_AUTH=""  # "API_KEY:API_SECRET" for Cloud/Platform
```

### Step 2: Create Schema File

```bash
cat > /tmp/Transaction.avsc << 'EOF'
{
  "type": "record",
  "name": "Transaction",
  "namespace": "com.bank.events",
  "doc": "Financial transaction with data contract rules",
  "fields": [
    {"name": "transactionId", "type": "string", "doc": "Unique transaction ID"},
    {"name": "accountId", "type": "string", "doc": "Source account"},
    {"name": "amount", "type": "long", "doc": "Amount in cents (must be positive)"},
    {"name": "currency", "type": "string", "default": "USD", "doc": "ISO 4217 currency"},
    {"name": "email", "type": ["null", "string"], "default": null, "doc": "Customer email"},
    {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}}
  ]
}
EOF
```

### Step 3: Create Rules File

```bash
cat > /tmp/Transaction.rules.json << 'EOF'
{
  "ruleSet": {
    "domainRules": [
      {
        "name": "positiveAmount",
        "doc": "Transaction amount must be positive",
        "kind": "CONDITION",
        "type": "CEL",
        "mode": "WRITE",
        "expr": "message.amount > 0",
        "onFailure": "ERROR"
      },
      {
        "name": "validCurrency",
        "doc": "Must be valid ISO 4217 currency",
        "kind": "CONDITION",
        "type": "CEL",
        "mode": "WRITE",
        "expr": "message.currency in ['USD', 'EUR', 'GBP', 'JPY', 'CAD']",
        "onFailure": "ERROR"
      },
      {
        "name": "validEmail",
        "doc": "Email format validation",
        "kind": "CONDITION",
        "type": "CEL",
        "mode": "WRITE",
        "expr": "message.email == null || message.email.matches('^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\\\.[a-zA-Z]{2,}$')",
        "onFailure": "DLQ"
      }
    ]
  },
  "metadata": {
    "properties": {
      "owner": "payments-team",
      "compliance": "PCI-DSS",
      "classification": "confidential"
    }
  }
}
EOF
```

### Step 4: Register the Data Contract

```bash
# Combine schema + rules and register
jq -s '{
  schemaType: "AVRO",
  schema: (.[0] | @json),
  ruleSet: .[1].ruleSet,
  metadata: .[1].metadata
}' /tmp/Transaction.avsc /tmp/Transaction.rules.json | \
  curl -s -X POST "$SR_URL/subjects/transactions-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @-
```

### Step 5: Verify the Data Contract

```bash
# Get schema with rules and metadata
curl -s "$SR_URL/subjects/transactions-value/versions/latest" \
  ${SR_AUTH:+-u "$SR_AUTH"} | jq

# Check rule count
curl -s "$SR_URL/subjects/transactions-value/versions/latest" \
  ${SR_AUTH:+-u "$SR_AUTH"} | jq '.ruleSet.domainRules | length'
# Output: 3
```

**That's it!** You now have a data contract that:
- Rejects transactions with non-positive amounts (ERROR)
- Rejects invalid currencies (ERROR)  
- Routes invalid emails to DLQ (DLQ)

---

## Data Contract Envelope Components

The Schema Registry data contract envelope contains:

1. **Schema** - The Avro/JSON/Protobuf schema definition
2. **References** - Links to shared schema types
3. **Metadata** - Tags, properties, and sensitive field markers
4. **RuleSet** - Domain rules (quality) and migration rules

## Rule Types

| Rule Type | Mode | Purpose |
|-----------|------|---------|
| **Quality (CONDITION)** | WRITE/READ | Validate data against business rules |
| **Transformation (TRANSFORM)** | WRITE/READ | Modify data (masking, normalization) |
| **Encryption (ENCRYPT)** | WRITE | Field-level encryption on produce |
| **Decryption (DECRYPT)** | READ | Field-level decryption on consume |
| **Migration (UPGRADE/DOWNGRADE)** | READ | Transform between schema versions |

## Scope and Roles

Rules execute at different points:

- **Producer (`mode: WRITE`)**: Rules execute BEFORE data is sent to Kafka
- **Consumer (`mode: READ`)**: Rules execute AFTER data is read from Kafka
- **Both**: Migration rules can apply in either direction

## Quality Rules Library (33 Patterns)

| # | Rule | Type | Description | Failure |
|---|------|------|-------------|---------|
| 1 | `validEmail` | CONDITION | RFC 5322 email format | DLQ |
| 2 | `validSSN` | CONDITION | US SSN format (excludes invalid ranges) | ERROR |
| 3 | `maskSSN` | TRANSFORM | Shows only last 4 digits | N/A |
| 4 | `validAge` | CONDITION | Age 0-150 | ERROR |
| 5 | `adultRequired` | CONDITION | Age >= 18 | ERROR |
| 6 | `validPhoneE164` | CONDITION | E.164 international format | DLQ |
| 7 | `validCurrency` | CONDITION | ISO 4217 codes | ERROR |
| 8 | `positiveAmount` | CONDITION | Amount > 0 | ERROR |
| 9 | `amlAmountCheck` | CONDITION | >$10K requires approval | DLQ |
| 10 | `validCreditCardFormat` | CONDITION | 13-19 digits | ERROR |
| 11 | `maskCreditCard` | TRANSFORM | Shows only last 4 digits | N/A |
| 12 | `validRoutingNumber` | CONDITION | US ABA 9 digits | ERROR |
| 13 | `validZipCode` | CONDITION | US ZIP or ZIP+4 | DLQ |
| 14 | `validCountryCode` | CONDITION | ISO 3166-1 alpha-2 | ERROR |
| 15 | `validAccountNumber` | CONDITION | 2 letters + 10-18 digits | ERROR |
| 16 | `nonNegativeBalance` | CONDITION | Balance >= 0 | ERROR |
| 17 | `validFraudScore` | CONDITION | Score 0-100 | ERROR |
| 18 | `highFraudScoreAlert` | CONDITION | Score < 75 | DLQ |
| 19 | `addressPresent` | CONDITION | Address with non-empty street/city | ERROR |
| 20 | `validHostname` | CONDITION | Valid DNS hostname format | ERROR |
| 21 | `validUUID` | CONDITION | UUID v4 format | ERROR |
| 22 | `validUSPhone10` | CONDITION | US phone 10 digits (valid area code) | DLQ |
| 23 | `validChannel` | CONDITION | Enum: MOBILE, WEB, BRANCH, ATM, PHONE, API | ERROR |
| 24 | `validAdultAge` | CONDITION | Age range 18-120 | ERROR |
| 25 | `validDateChronology` | CONDITION | End date after start date | ERROR |
| 26 | `validUSStateCode` | CONDITION | Valid US state/territory codes | ERROR |
| 27 | `businessTaxIdRequired` | CONDITION | Business accounts need EIN | ERROR |
| 28 | `piiFieldsValid` | CONDITION | SSN and DOB format validation | ERROR |
| 29 | `emailXorPhone` | CONDITION | Exactly one of email/phone (XOR) | ERROR |
| 30 | `emailOrPhoneRequired` | CONDITION | At least one of email/phone (OR) | ERROR |
| 31 | `orderTotalTolerance` | CONDITION | Total matches items sum ±$0.01 | ERROR |
| 32 | `timestampFreshness` | CONDITION | Event not older than 24 hours | DLQ |
| 33 | `requiredNonEmpty` | CONDITION | Field present and non-empty | ERROR |

## CEL Expression Reference

Copy these expressions into your `ruleSet.domainRules`:

```json
// 1. Email validation
{"name": "validEmail", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.email == null || message.email.matches('^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\\\.[a-zA-Z]{2,}$')",
 "onFailure": "DLQ"}

// 2. SSN validation (US)
{"name": "validSSN", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.ssn == null || message.ssn.matches('^(?!000|666|9\\\\d{2})\\\\d{3}-(?!00)\\\\d{2}-(?!0000)\\\\d{4}$')",
 "onFailure": "ERROR"}

// 3. SSN masking (read-side)
{"name": "maskSSN", "kind": "TRANSFORM", "type": "CEL", "mode": "READ",
 "expr": "message.ssn == null ? null : '***-**-' + message.ssn.substring(message.ssn.size() - 4)"}

// 4. Age validation (0-150)
{"name": "validAge", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.age == null || (message.age >= 0 && message.age <= 150)",
 "onFailure": "ERROR"}

// 5. Adult requirement (18+)
{"name": "adultRequired", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.age == null || message.age >= 18",
 "onFailure": "ERROR"}

// 6. Phone E.164 format
{"name": "validPhoneE164", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.phone == null || message.phone.matches('^\\\\+[1-9]\\\\d{1,14}$')",
 "onFailure": "DLQ"}

// 7. ISO 4217 currency
{"name": "validCurrency", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.currency in ['USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF', 'CNY', 'INR', 'MXN']",
 "onFailure": "ERROR"}

// 8. Positive amount
{"name": "positiveAmount", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.amount > 0",
 "onFailure": "ERROR"}

// 9. AML threshold ($10K)
{"name": "amlAmountCheck", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.amount <= 10000 || message.amlApproved == true",
 "onFailure": "DLQ"}

// 10. Credit card format (13-19 digits)
{"name": "validCreditCardFormat", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.cardNumber == null || message.cardNumber.matches('^[0-9]{13,19}$')",
 "onFailure": "ERROR"}

// 11. Credit card masking
{"name": "maskCreditCard", "kind": "TRANSFORM", "type": "CEL", "mode": "READ",
 "expr": "message.cardNumber == null ? null : '****-****-****-' + message.cardNumber.substring(message.cardNumber.size() - 4)"}

// 12. US ABA routing number (9 digits)
{"name": "validRoutingNumber", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.routingNumber == null || message.routingNumber.matches('^[0-9]{9}$')",
 "onFailure": "ERROR"}

// 13. US ZIP code
{"name": "validZipCode", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.zipCode == null || message.zipCode.matches('^[0-9]{5}(-[0-9]{4})?$')",
 "onFailure": "DLQ"}

// 14. ISO 3166-1 alpha-2 country code
{"name": "validCountryCode", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.country == null || message.country.matches('^[A-Z]{2}$')",
 "onFailure": "ERROR"}

// 15. Account number format
{"name": "validAccountNumber", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.accountNumber.matches('^[A-Z]{2}[0-9]{10,18}$')",
 "onFailure": "ERROR"}

// 16. Non-negative balance
{"name": "nonNegativeBalance", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.balance >= 0",
 "onFailure": "ERROR"}

// 17. Fraud score range (0-100)
{"name": "validFraudScore", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.fraudScore >= 0 && message.fraudScore <= 100",
 "onFailure": "ERROR"}

// 18. High fraud score alert
{"name": "highFraudScoreAlert", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.fraudScore < 75",
 "onFailure": "DLQ"}

// 19. Address present
{"name": "addressPresent", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "has(message.address) && message.address.street != '' && message.address.city != ''",
 "onFailure": "ERROR"}

// 20. Valid hostname
{"name": "validHostname", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.hostname == null || message.hostname.matches('^([a-zA-Z0-9]([a-zA-Z0-9\\\\-]{0,61}[a-zA-Z0-9])?\\\\.)+[a-zA-Z]{2,}$')",
 "onFailure": "ERROR"}

// 21. Valid UUID
{"name": "validUUID", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.id == null || message.id.matches('^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$')",
 "onFailure": "ERROR"}

// 22. US phone 10 digits
{"name": "validUSPhone10", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.phone == null || message.phone.matches('^[2-9]\\\\d{2}[2-9]\\\\d{6}$')",
 "onFailure": "DLQ"}

// 23. Valid channel enum
{"name": "validChannel", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.channel in ['MOBILE', 'WEB', 'BRANCH', 'ATM', 'PHONE', 'API']",
 "onFailure": "ERROR"}

// 24. Adult age range (18-120)
{"name": "validAdultAge", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.age == null || (message.age >= 18 && message.age <= 120)",
 "onFailure": "ERROR"}

// 25. Date chronology (end > start)
{"name": "validDateChronology", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.startDate == null || message.endDate == null || timestamp(message.endDate) > timestamp(message.startDate)",
 "onFailure": "ERROR"}

// 26. US state codes
{"name": "validUSStateCode", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.state == null || message.state in ['AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT','VA','WA','WV','WI','WY','DC','PR','VI','GU','AS','MP']",
 "onFailure": "ERROR"}

// 27. Business Tax ID required
{"name": "businessTaxIdRequired", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "message.accountType != 'BUSINESS' || (has(message.taxId) && message.taxId.matches('^\\\\d{2}-\\\\d{7}$'))",
 "onFailure": "ERROR"}

// 28. PII fields validation
{"name": "piiFieldsValid", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "(message.ssn == null || message.ssn.matches('^\\\\d{3}-\\\\d{2}-\\\\d{4}$')) && (message.dateOfBirth == null || message.dateOfBirth.matches('^\\\\d{4}-\\\\d{2}-\\\\d{2}$'))",
 "onFailure": "ERROR"}

// 29. Email XOR phone (exactly one)
{"name": "emailXorPhone", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "(has(message.email) && message.email != '' && (!has(message.phone) || message.phone == '')) || (has(message.phone) && message.phone != '' && (!has(message.email) || message.email == ''))",
 "onFailure": "ERROR"}

// 30. Email OR phone required (at least one)
{"name": "emailOrPhoneRequired", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "(has(message.email) && message.email != '') || (has(message.phone) && message.phone != '')",
 "onFailure": "ERROR"}

// 31. Order total tolerance
{"name": "orderTotalTolerance", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "math.abs(message.total - message.itemsSum) <= 0.01",
 "onFailure": "ERROR"}

// 32. Timestamp freshness (24h)
{"name": "timestampFreshness", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "!has(message.eventTime) || (now - timestamp(message.eventTime)) < duration('24h')",
 "onFailure": "DLQ"}

// 33. Required non-empty
{"name": "requiredNonEmpty", "kind": "CONDITION", "type": "CEL", "mode": "WRITE",
 "expr": "has(message.value) && message.value != ''",
 "onFailure": "ERROR"}
```

## Custom Java Rule Implementation

For validation logic that CEL can't express (e.g., Luhn algorithm):

```java
public interface CustomValidationRule<T extends SpecificRecord> {
    String getName();
    boolean validate(T record);
    String getErrorMessage(T record);
    FailureAction getFailureAction();
    
    enum FailureAction { ERROR, DLQ, LOG_WARN, SKIP }
}
```

### Example: Luhn Checksum

```java
public class LuhnValidationRule<T> implements CustomValidationRule<T> {
    
    @Override
    public boolean validate(T record) {
        String cardNumber = extractCardNumber(record);
        return isValidLuhn(cardNumber);
    }
    
    private boolean isValidLuhn(String number) {
        int sum = 0;
        boolean alternate = false;
        for (int i = number.length() - 1; i >= 0; i--) {
            int digit = Character.getNumericValue(number.charAt(i));
            if (alternate) {
                digit *= 2;
                if (digit > 9) digit -= 9;
            }
            sum += digit;
            alternate = !alternate;
        }
        return sum % 10 == 0;
    }
}
```

## Validating Producer

Wraps Kafka producer to execute rules before sending:

```java
List<CustomValidationRule<Transaction>> rules = List.of(
    new LuhnValidationRule<>(tx -> tx.getCardNumber()),
    new PositiveAmountRule<>()
);

ValidatingProducer<Transaction> producer = ValidatingProducer.builder(kafkaProducer)
    .withRules(rules)
    .withDLQ(dlqProducer, "transactions-dlq")
    .build();

// Rules executed before send
producer.send("transactions", tx.getTransactionId(), transaction);
```

## File Organization for Schemas and Rules

**Keep schemas and rules in separate files** — this is how production teams manage them:

```
schemas/
├── com/bank/events/
│   ├── Transaction.avsc        # Schema definition only
│   └── Transaction.rules.json  # Rules and metadata (separate file)
```

### Schema File (Transaction.avsc)

```json
{
  "type": "record",
  "name": "Transaction",
  "namespace": "com.bank.events",
  "doc": "Financial transaction event",
  "fields": [
    {"name": "transactionId", "type": "string", "doc": "Unique ID"},
    {"name": "accountId", "type": "string", "doc": "Source account"},
    {"name": "amount", "type": "long", "doc": "Amount in cents"},
    {"name": "ssn", "type": ["null", "string"], "default": null, "doc": "Customer SSN"}
  ]
}
```

### Rules File (Transaction.rules.json)

```json
{
  "ruleSet": {
    "domainRules": [
      {
        "name": "positiveAmount",
        "kind": "CONDITION",
        "type": "CEL",
        "mode": "WRITE",
        "expr": "message.amount > 0",
        "onFailure": "ERROR"
      },
      {
        "name": "maskSSN",
        "kind": "TRANSFORM",
        "type": "CEL",
        "mode": "READ",
        "expr": "'***-**-' + message.ssn.substring(message.ssn.size() - 4)"
      }
    ]
  },
  "metadata": {
    "properties": {
      "owner": "payments-team",
      "compliance": "PCI-DSS"
    },
    "tags": {
      "ssn": ["PII", "SENSITIVE"]
    }
  }
}
```

### Register with Combined Payload

```bash
# Combine schema + rules into registration payload and register
jq -s '{
  schemaType: "AVRO",
  schema: (.[0] | @json),
  ruleSet: .[1].ruleSet,
  metadata: .[1].metadata
}' schemas/Transaction.avsc schemas/Transaction.rules.json | \
  curl -s -X POST "$SR_URL/subjects/transactions-value/versions?normalize=true" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    ${SR_AUTH:+-u "$SR_AUTH"} \
    -d @-
```

This separation allows:
- **Developers**: Focus on schema structure
- **Compliance team**: Review rules independently
- **CI/CD**: Validate each file separately before registration
```

## Data Encryption Rules

Field-level encryption for PII, PCI-DSS, and HIPAA compliance.

### Encryption Providers

| Provider | Config Type | Use Case |
|----------|-------------|----------|
| AWS KMS | `aws-kms` | AWS environments |
| Azure Key Vault | `azure-kms` | Azure environments |
| GCP Cloud KMS | `gcp-kms` | GCP environments |
| HashiCorp Vault | `hcvault` | Multi-cloud, on-prem |
| Local (testing only) | `local-kms` | Development only |

### Encryption Rule Example

```json
{
  "name": "encrypt-ssn",
  "kind": "TRANSFORM",
  "mode": "WRITE",
  "type": "ENCRYPT",
  "tags": ["PII"],
  "params": {
    "encrypt.kek.name": "aws-kms-key",
    "encrypt.kms.type": "aws-kms",
    "encrypt.kms.key.id": "arn:aws:kms:us-east-1:123456789:key/my-key"
  },
  "onFailure": "ERROR"
}
```

### Decryption Rule (Consumer Side)

```json
{
  "name": "decrypt-ssn",
  "kind": "TRANSFORM",
  "mode": "READ",
  "type": "DECRYPT",
  "tags": ["PII"],
  "params": {
    "encrypt.kek.name": "aws-kms-key",
    "encrypt.kms.type": "aws-kms",
    "encrypt.kms.key.id": "arn:aws:kms:us-east-1:123456789:key/my-key"
  },
  "onFailure": "ERROR"
}
```

### Field Tagging for Encryption

Tag sensitive fields in your Avro schema:

```json
{
  "name": "ssn",
  "type": ["null", "string"],
  "default": null,
  "confluent:tags": ["PII"]
}
```

## Migration Rules (JSONATA)

For schema evolution helpers:

```json
{
  "migrationRules": [
    {
      "name": "upgradeV1toV2",
      "kind": "TRANSFORM",
      "type": "JSONATA",
      "mode": "UPGRADE",
      "expr": "$ ~> |$|{'currency': 'USD'}|"
    },
    {
      "name": "downgradeV2toV1",
      "kind": "TRANSFORM",
      "type": "JSONATA",
      "mode": "DOWNGRADE",
      "expr": "$ ~> |$|{}, ['currency']|"
    }
  ]
}
```

## Global Metadata and Rules

Global metadata and rules allow you to set organization-wide defaults that apply to ALL subjects.

### Metadata Hierarchy (Most Specific Wins)

```
Schema-level metadata (highest priority)
    ↓
Subject-level default metadata
    ↓
Global default metadata (lowest priority)
```

### Setting Global Metadata

```java
// Organization-wide metadata defaults
Map<String, String> globalProperties = Map.of(
    "organization", "Acme Bank",
    "dataClassification", "internal",      // Default classification
    "complianceFramework", "SOX,GLBA",     // Regulatory requirements
    "retentionPolicy", "7-years"           // Default retention
);

Set<String> globalSensitiveFields = Set.of(
    "$.ssn", "$.accountNumber", "$.cardNumber", "$.dateOfBirth"
);

Set<String> globalTags = Set.of("banking", "production", "governed");

Metadata globalMetadata = new Metadata(globalTags, globalProperties, globalSensitiveFields);

Config config = new Config();
config.setDefaultMetadata(globalMetadata);

// null subject = global config
client.updateConfig(null, config);
```

### Setting Global Rules

```java
List<Rule> globalRules = new ArrayList<>();

// Email validation for ALL schemas
globalRules.add(new Rule(
    "global-email-validation",
    "Validate email format organization-wide",
    Rule.RuleKind.CONDITION,
    Rule.RuleMode.WRITE,
    "CEL_FIELD",
    Collections.singleton("EMAIL"),
    null,
    "message.email.matches('^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$')",
    "NONE",
    "ERROR",
    false,
    null
));

// Non-negative amounts for ALL schemas
globalRules.add(new Rule(
    "global-non-negative-amount",
    "Monetary amounts must be >= 0",
    Rule.RuleKind.CONDITION,
    Rule.RuleMode.WRITE,
    "CEL_FIELD",
    Collections.singleton("AMOUNT"),
    null,
    "message.amount >= 0",
    "NONE",
    "ERROR",
    false,
    null
));

RuleSet globalRuleSet = new RuleSet(globalRules, null);

Config config = new Config();
config.setDefaultRuleSet(globalRuleSet);

client.updateConfig(null, config);
```

### Subject-Level Overrides

Override global defaults for specific subjects:

```java
// Payment topics need stricter rules
Map<String, String> paymentProperties = Map.of(
    "dataClassification", "confidential",  // Override: higher classification
    "pciDssScope", "in-scope",             // Additional metadata
    "auditLevel", "full"
);

List<Rule> paymentRules = List.of(
    new Rule("luhn-check", "Card numbers must pass Luhn", ...)
);

Config paymentConfig = new Config();
paymentConfig.setDefaultMetadata(new Metadata(paymentTags, paymentProperties, null));
paymentConfig.setDefaultRuleSet(new RuleSet(paymentRules, null));

// Apply to specific subject
client.updateConfig("payment-transactions-value", paymentConfig);
```

### Querying by Metadata

```java
// Find all subjects with PII data
for (String subject : client.getAllSubjects()) {
    Config config = client.getConfig(subject);
    if (config.getDefaultMetadata() != null && 
        config.getDefaultMetadata().getSensitive() != null &&
        !config.getDefaultMetadata().getSensitive().isEmpty()) {
        
        log.info("PII found in '{}': {}", subject, 
            config.getDefaultMetadata().getSensitive());
    }
}

// Group by data classification
Map<String, List<String>> byClassification = subjects.stream()
    .collect(Collectors.groupingBy(s -> 
        getClassification(client, s)));
```

### Global Metadata Use Cases

| Use Case | Metadata Property | Example Value |
|----------|------------------|---------------|
| Data Classification | `dataClassification` | `public`, `internal`, `confidential`, `restricted` |
| Compliance | `complianceFramework` | `SOX`, `GDPR`, `PCI-DSS`, `HIPAA` |
| Retention | `retentionPolicy` | `7-years`, `forever`, `90-days` |
| Ownership | `owner` | `payments-team@company.com` |
| Environment | `environment` | `production`, `staging`, `dev` |
| PII Markers | `sensitive` (paths) | `$.ssn`, `$.email`, `$.cardNumber` |

### Global Rules Use Cases

| Rule Type | Purpose | Example |
|-----------|---------|---------|
| Email Validation | Validate all email fields | CEL regex pattern |
| Phone Validation | E.164 format enforcement | CEL regex pattern |
| Amount Non-Negative | Prevent negative monetary values | `message.amount >= 0` |
| Timestamp Freshness | Reject stale events | `(now - timestamp) < duration('24h')` |
| Field Tagging | Auto-encrypt PII fields | `ENCRYPT` rule with tags |

## Project Structure

```
chapter-07-data-contracts/
├── src/main/avro/
│   └── com/bank/ch07/
│       └── Transaction.avsc
├── src/main/java/
│   └── com/bank/ch07/
│       ├── ValidatingProducer.java          # Producer with rule validation
│       └── rules/
│           ├── CustomValidationRule.java    # Custom rule interface
│           ├── RuleExecutor.java            # Rule orchestration
│           └── LuhnValidationRule.java      # Luhn checksum example
└── README.md                                # 33 CEL rules documented here
```

## Limitations

Be aware of these limitations when using Data Contracts:

1. **CEL Expression Limitations**
   - No external HTTP calls from CEL
   - Limited string manipulation functions
   - No access to Kafka headers or metadata in CEL

2. **Encryption Limitations**
   - Encrypted fields cannot be used in Kafka Streams joins/aggregations
   - Schema evolution is limited for encrypted fields
   - Performance overhead (KMS calls, encryption/decryption)

3. **Migration Rule Limitations**
   - JSONATA complexity limits
   - Cannot access external data sources
   - Bidirectional migrations need careful testing

4. **Performance Considerations**
   - Each rule adds latency
   - KMS calls can be slow (use caching)
   - Complex CEL expressions impact throughput

5. **Compatibility**
   - Rules require Confluent Platform 7.0+ or Confluent Cloud
   - Not all rule types supported in all serialization formats

## Best Practices

1. **Use CEL for simple rules** - Regex patterns, range checks
2. **Use Java for complex rules** - Luhn, external lookups, cross-field validation
3. **Always specify `onFailure`** - ERROR or DLQ based on severity
4. **Use DLQ for recoverable issues** - Bad data that needs human review
5. **Use ERROR for critical violations** - Security, compliance failures
6. **Tag fields consistently** - Use standard tags: PII, CARD_NUMBER, PHI, SECRET
7. **Test migration rules bidirectionally** - UPGRADE and DOWNGRADE
8. **Document all rules** - Include `doc` field for every rule
9. **Version your rules** - Track rule changes in source control
10. **Monitor rule failures** - Set up alerts for DLQ and ERROR counts

## Next Chapter

[Chapter 8: Production Bulletproofing](../chapter-08-production/README.md) - CI/CD registration, version pinning, graceful degradation.
