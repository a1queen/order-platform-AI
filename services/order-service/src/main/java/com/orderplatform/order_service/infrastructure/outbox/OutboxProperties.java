package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Duration;
import java.util.Objects;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "order.outbox")
public record OutboxProperties(
		String topic,
		int topicPartitions,
		@DefaultValue("1") int topicReplicas,
		boolean schedulingEnabled,
		Duration pollInterval,
		int batchSize,
		int maxRetries,
		Duration sendTimeout,
		@DefaultValue("3s") Duration maxBlockTimeout,
		Backoff backoff
) {

	private static final Duration MIN_DURATION = Duration.ofMillis(1);
	private static final Duration CLAIM_LEASE_MARGIN = Duration.ofSeconds(30);

	public OutboxProperties {
		Objects.requireNonNull(topic, "topic must not be null");
		if (topic.isBlank()) {
			throw new IllegalArgumentException("topic must not be blank");
		}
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

	/**
	 * Worst-case per-event Kafka blocking budget combining synchronous producer blocking
	 * ({@code max.block.ms}) and broker acknowledgment wait ({@code sendTimeout}).
	 */
	public Duration perEventSendBudget() {
		return sendTimeout.plus(maxBlockTimeout);
	}

	/**
	 * Lease duration applied to {@code next_attempt_at} during the short claim transaction.
	 * Strictly exceeds the worst-case batch send window ({@code batchSize * (sendTimeout + maxBlockTimeout)}).
	 */
	public Duration claimLease() {
		return perEventSendBudget().multipliedBy(batchSize).plus(CLAIM_LEASE_MARGIN);
	}

	private static void requireAtLeastOneMillis(Duration value, String fieldName) {
		Objects.requireNonNull(value, fieldName + " must not be null");
		if (value.compareTo(MIN_DURATION) < 0) {
			throw new IllegalArgumentException(fieldName + " must be at least 1 ms");
		}
	}

	public record Backoff(
			Duration initialDelay,
			double multiplier,
			Duration maxDelay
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
