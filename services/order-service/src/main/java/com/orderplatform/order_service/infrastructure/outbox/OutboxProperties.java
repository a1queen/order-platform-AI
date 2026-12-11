package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Duration;
import java.util.Objects;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "order.outbox")
public record OutboxProperties(
		String topic,
		int topicPartitions,
		boolean schedulingEnabled,
		Duration pollInterval,
		int batchSize,
		int maxRetries,
		Duration sendTimeout,
		Backoff backoff
) {

	private static final Duration CLAIM_LEASE_MARGIN = Duration.ofSeconds(30);

	public OutboxProperties {
		Objects.requireNonNull(topic, "topic must not be null");
		if (topic.isBlank()) {
			throw new IllegalArgumentException("topic must not be blank");
		}
		if (topicPartitions < 1) {
			throw new IllegalArgumentException("topicPartitions must be at least 1");
		}
		Objects.requireNonNull(pollInterval, "pollInterval must not be null");
		if (pollInterval.isZero() || pollInterval.isNegative()) {
			throw new IllegalArgumentException("pollInterval must be positive");
		}
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
		if (maxRetries < 0) {
			throw new IllegalArgumentException("maxRetries must be >= 0");
		}
		Objects.requireNonNull(sendTimeout, "sendTimeout must not be null");
		if (sendTimeout.isZero() || sendTimeout.isNegative()) {
			throw new IllegalArgumentException("sendTimeout must be positive");
		}
		Objects.requireNonNull(backoff, "backoff must not be null");
	}

	/**
	 * Lease duration applied to {@code next_attempt_at} during the short claim transaction.
	 * Strictly exceeds the worst-case batch send window ({@code batchSize * sendTimeout}).
	 */
	public Duration claimLease() {
		return sendTimeout.multipliedBy(batchSize).plus(CLAIM_LEASE_MARGIN);
	}

	public record Backoff(
			Duration initialDelay,
			double multiplier,
			Duration maxDelay
	) {

		public Backoff {
			Objects.requireNonNull(initialDelay, "initialDelay must not be null");
			if (initialDelay.isZero() || initialDelay.isNegative()) {
				throw new IllegalArgumentException("initialDelay must be positive");
			}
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
