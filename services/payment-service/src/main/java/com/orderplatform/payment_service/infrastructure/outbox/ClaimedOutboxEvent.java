package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

public record ClaimedOutboxEvent(
		UUID id,
		String aggregateType,
		UUID aggregateId,
		String eventType,
		int schemaVersion,
		String payload,
		int retryCount,
		Instant claimedUntil,
		Instant createdAt
) {

	public ClaimedOutboxEvent {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(aggregateType, "aggregateType must not be null");
		Objects.requireNonNull(aggregateId, "aggregateId must not be null");
		Objects.requireNonNull(eventType, "eventType must not be null");
		if (schemaVersion < 1) {
			throw new IllegalArgumentException("schemaVersion must be >= 1");
		}
		Objects.requireNonNull(payload, "payload must not be null");
		if (retryCount < 0) {
			throw new IllegalArgumentException("retryCount must be >= 0");
		}
		claimedUntil = Objects.requireNonNull(claimedUntil, "claimedUntil must not be null")
				.truncatedTo(ChronoUnit.MICROS);
		createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null")
				.truncatedTo(ChronoUnit.MICROS);
	}

}