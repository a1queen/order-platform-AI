package com.orderplatform.payment_service.infrastructure.retention;

import java.time.Duration;
import java.util.Objects;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "payment.retention")
public record PaymentRetentionProperties(
		@DefaultValue("true") boolean enabled,
		@DefaultValue("true") boolean schedulingEnabled,
		@DefaultValue("30d") Duration outboxTtl,
		@DefaultValue("8d") Duration processedEventsTtl,
		@DefaultValue("1h") Duration pollInterval,
		@DefaultValue("1000") int batchSize
) {

	private static final Duration MIN_DURATION = Duration.ofMillis(1);
	private static final Duration MIN_PROCESSED_EVENTS_TTL = Duration.ofDays(8);

	public PaymentRetentionProperties {
		requireAtLeastOneMillis(outboxTtl, "outboxTtl");
		requireAtLeastOneMillis(processedEventsTtl, "processedEventsTtl");
		if (processedEventsTtl.compareTo(MIN_PROCESSED_EVENTS_TTL) < 0) {
			throw new IllegalArgumentException("processedEventsTtl must be at least 8 days");
		}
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