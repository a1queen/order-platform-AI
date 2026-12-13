# Contracts

Event and API contracts shared between services (e.g. Kafka event schemas, saga specifications, OpenAPI specs).

Services must not share code modules. Each service maps these contracts to its own internal classes.

## Structure
- `events/*.schema.json`: Versioned JSON Schema Draft 2020-12 domain event contracts (`order-created.v1`, `payment-succeeded.v1`, `payment-failed.v1`).
- `events/examples/*.json`: Shared valid and invalid golden fixtures consumed by parameterized contract tests in both services (never packaged into production JARs).
- `saga/order-payment.md`: Single source of truth for the asynchronous Order <-> Payment saga specification.
