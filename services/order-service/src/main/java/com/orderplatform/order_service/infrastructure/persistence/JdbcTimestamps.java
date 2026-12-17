package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

final class JdbcTimestamps {

	private JdbcTimestamps() {
	}

	static OffsetDateTime toUtcMicros(Instant instant) {
		Objects.requireNonNull(instant, "instant must not be null");
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

}
