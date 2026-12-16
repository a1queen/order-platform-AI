package com.orderplatform.order_service.application;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

public record OrderCursor(Instant createdAt, UUID id) {

	public OrderCursor {
		createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null").truncatedTo(ChronoUnit.MICROS);
		Objects.requireNonNull(id, "id must not be null");
	}

}