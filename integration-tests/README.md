# Integration Tests

End-to-end integration tests demonstrating complete banking flows with Kafka and Schema Registry.

## Running Tests

```bash
# Run integration tests (requires Docker)
mvn verify -Pintegration
```

## Test Coverage

| Test | Description |
|------|-------------|
| `testProduceConsumeAccountEvent` | Complete produce/consume flow with Avro |
| `testSchemaEvolutionBackwardCompatible` | Schema evolution compatibility |
| `testTopicNameStrategySubject` | Verify subject naming |

## Infrastructure

Tests use Testcontainers for isolated environments:
- Confluent Kafka 7.6.0
- Confluent Schema Registry 7.6.0

## Project Structure

```
integration-tests/
├── src/main/avro/
│   └── com/bank/integration/
│       └── AccountEvent.avsc
├── src/test/java/
│   └── com/bank/integration/
│       └── EndToEndBankingFlowIT.java
└── README.md
```
