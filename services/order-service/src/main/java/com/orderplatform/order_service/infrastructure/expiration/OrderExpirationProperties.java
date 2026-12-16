package com.orderplatform.order_service.infrastructure.expiration;

import java.time.Duration;
import java.util.Objects;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "order.expiration")
public record OrderExpirationProperties(
		@DefaultValue("true") boolean enabled,
		@DefaultValue("true") boolean schedulingEnabled,
		@DefaultValue("30m") Duration ttl,
		@DefaultValue("1000ms") Duration pollInterval,
		@DefaultValue("100") int batchSize
) {

	private static final Duration MIN_DURATION = Duration.ofMillis(1);

	public OrderExpirationProperties {
		requireAtLeastOneMillis(ttl, "ttl");
		requireAtLeastOneMillis(pollInterval, "pollInterval");
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
	}

	private static void requireAtLeastOneMillis(Duration value, String fieldName) {
		Objects.requireNonNull(value, fieldName + " must not be null");
		if (value.compareTo(MIN_DURATION) < 0) {
			throw new IllegalArgumentException(fieldName + " must be at least 1 ms");
		}
	}

}