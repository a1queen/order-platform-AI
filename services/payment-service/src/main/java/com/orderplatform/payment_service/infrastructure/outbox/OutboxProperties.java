package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Duration;
import java.util.Objects;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "payment.outbox")
public record OutboxProperties(
		@DefaultValue("payment.events") String topic,
		@DefaultValue("3") int topicPartitions,
		@DefaultValue("1") int topicReplicas,
		@DefaultValue("true") boolean schedulingEnabled,
		@DefaultValue("1000ms") Duration pollInterval,
		@DefaultValue("20") int batchSize,
		@DefaultValue("5") int maxRetries,
		@DefaultValue("5s") Duration sendTimeout,
		@DefaultValue("3s") Duration maxBlockTimeout,
		@DefaultValue Backoff backoff
) {

	private static final Duration MIN_DURATION = Duration.ofMillis(1);
	private static final Duration CLAIM_LEASE_MARGIN = Duration.ofSeconds(30);

	public OutboxProperties {
		requireTrimmedNonBlank(topic, "topic");
		if (topicPartitions < 1) {
			throw new IllegalArgumentException("topicPartitions must be at least 1");
		}
		if (topicReplicas < 1) {
			throw new IllegalArgumentException("topicReplicas must be at least 1");
		}
		requireAtLeastOneMillis(pollInterval, "pollInterval");
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
		if (maxRetries < 0) {
			throw new IllegalArgumentException("maxRetries must be >= 0");
		}
		requireAtLeastOneMillis(sendTimeout, "sendTimeout");
		requireAtLeastOneMillis(maxBlockTimeout, "maxBlockTimeout");
		Objects.requireNonNull(backoff, "backoff must not be null");
	}

	public Duration perEventSendBudget() {
		return sendTimeout.plus(maxBlockTimeout);
	}

	public Duration claimLease() {
		return perEventSendBudget().multipliedBy(batchSize).plus(CLAIM_LEASE_MARGIN);
	}

	private static void requireTrimmedNonBlank(String value, String name) {
		Objects.requireNonNull(value, name + " must not be null");
		if (value.isBlank() || !value.equals(value.trim())) {
			throw new IllegalArgumentException(name + " must be non-blank and trimmed");
		}
	}

	private static void requireAtLeastOneMillis(Duration value, String name) {
		Objects.requireNonNull(value, name + " must not be null");
		if (value.compareTo(MIN_DURATION) < 0) {
			throw new IllegalArgumentException(name + " must be at least 1 ms");
		}
	}

	public record Backoff(
			@DefaultValue("1s") Duration initialDelay,
			@DefaultValue("2.0") double multiplier,
			@DefaultValue("60s") Duration maxDelay
	) {

		public Backoff {
			requireAtLeastOneMillis(initialDelay, "initialDelay");
			if (!Double.isFinite(multiplier) || multiplier < 1.0) {
				throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
			}
			Objects.requireNonNull(maxDelay, "maxDelay must not be null");
			if (maxDelay.compareTo(initialDelay) < 0) {
				throw new IllegalArgumentException("maxDelay must be >= initialDelay");
			}
		}

	}

}