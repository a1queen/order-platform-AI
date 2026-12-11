---
name: add-event
description: Standard procedure for adding a versioned asynchronous domain event contract in `contracts/events/` and wiring its producer/consumer payload.
---

# Add Domain Event Skill

When introducing a new Kafka domain event:

1. **Create the contract first** under `contracts/events/<event-name>.v<N>.schema.json` (JSON Schema Draft 2020-12).
2. **Use the standard event envelope**:
    - `eventId`: UUID (unique per published event, used for consumer idempotency)
    - `eventType`: dot-separated lowercase name (e.g., `order.created`, `payment.completed`)
    - `schemaVersion`: integer (starting at `1`)
    - `occurredAt`: ISO-8601 UTC timestamp with microsecond precision (`Z`)
    - `aggregateId`: UUID of the owning aggregate (also used as the Kafka message key to guarantee per-aggregate partition ordering)
    - `payload`: event-specific business object
3. **Money & types in payload**:
    - Serialize monetary amounts as JSON strings with fixed 4 decimal places matching `NUMERIC(19, 4)`.
    - Use 3-letter uppercase ISO 4217 currency codes.
4. **Kafka headers**:
    - Include `event-id`, `event-type`, and `schema-version` headers on every produced Kafka record.
5. **Verification**:
    - Add a test verifying that the serialized JSON produced by the service conforms to the schema fields and types defined in `contracts/events/`.