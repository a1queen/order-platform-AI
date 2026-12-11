package com.orderplatform.order_service.infrastructure.outbox;

import java.util.Objects;
import java.util.UUID;

public record OutboxMessage(
		UUID eventId,
		String topic,
		UUID aggregateId,
		String eventType,
		int schemaVersion,
		String payload
) {

	public OutboxMessage {
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(topic, "topic must not be null");
		if (topic.isBlank()) {
			throw new IllegalArgumentException("topic must not be blank");
		}
		Objects.requireNonNull(aggregateId, "aggregateId must not be null");
		Objects.requireNonNull(eventType, "eventType must not be null");
		if (eventType.isBlank()) {
			throw new IllegalArgumentException("eventType must not be blank");
		}
		if (schemaVersion < 1) {
			throw new IllegalArgumentException("schemaVersion must be >= 1");
		}
		Objects.requireNonNull(payload, "payload must not be null");
	}

}
