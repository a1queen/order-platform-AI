package com.orderplatform.payment_service.infrastructure.outbox;

import java.util.Objects;
import java.util.UUID;

public record OutboxMessage(
		String topic,
		UUID eventId,
		UUID aggregateId,
		String eventType,
		int schemaVersion,
		String payload
) {

	public OutboxMessage {
		requireTrimmedNonBlank(topic, "topic");
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(aggregateId, "aggregateId must not be null");
		requireTrimmedNonBlank(eventType, "eventType");
		if (schemaVersion < 1) {
			throw new IllegalArgumentException("schemaVersion must be >= 1");
		}
		Objects.requireNonNull(payload, "payload must not be null");
	}

	private static void requireTrimmedNonBlank(String value, String name) {
		Objects.requireNonNull(value, name + " must not be null");
		if (value.isBlank() || !value.equals(value.trim())) {
			throw new IllegalArgumentException(name + " must be non-blank and trimmed");
		}
	}

}