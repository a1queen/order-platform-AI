package com.orderplatform.payment_service.infrastructure.kafka;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Typed configuration properties for {@code order.events} dead-letter topic routing, listener graceful shutdown,
 * and bounded blocking retries.
 */
@ConfigurationProperties(prefix = "payment.kafka")
public record KafkaErrorHandlingProperties(
		@DefaultValue("order.events.dlt") String dltTopic,
		@DefaultValue("3") int dltTopicPartitions,
		@DefaultValue("1") short dltTopicReplicas,
		@DefaultValue("25s") Duration shutdownTimeout,
		@DefaultValue Retry retry
) {

	public KafkaErrorHandlingProperties {
		if (dltTopic == null || dltTopic.isBlank() || !dltTopic.strip().equals(dltTopic)) {
			throw new IllegalArgumentException("payment.kafka.dlt-topic must be non-blank and trimmed");
		}
		if (dltTopicPartitions < 3) {
			throw new IllegalArgumentException("payment.kafka.dlt-topic-partitions must be at least 3");
		}
		if (dltTopicReplicas < 1) {
			throw new IllegalArgumentException("payment.kafka.dlt-topic-replicas must be at least 1");
		}
		if (shutdownTimeout == null || shutdownTimeout.toMillis() < 1) {
			throw new IllegalArgumentException("payment.kafka.shutdown-timeout must be >= 1ms");
		}
		if (retry == null) {
			retry = new Retry(2, Duration.ofMillis(1000), 2.0, Duration.ofMillis(2000));
		}
	}

	public record Retry(
			@DefaultValue("2") int maxRetries,
			@DefaultValue("1000ms") Duration initialInterval,
			@DefaultValue("2.0") double multiplier,
			@DefaultValue("2000ms") Duration maxInterval
	) {

		public Retry {
			if (maxRetries < 0) {
				throw new IllegalArgumentException("payment.kafka.retry.max-retries must be >= 0");
			}
			if (initialInterval == null || initialInterval.toMillis() < 1) {
				throw new IllegalArgumentException("payment.kafka.retry.initial-interval must be >= 1ms");
			}
			if (Double.isNaN(multiplier) || Double.isInfinite(multiplier) || multiplier < 1.0) {
				throw new IllegalArgumentException("payment.kafka.retry.multiplier must be finite and >= 1.0");
			}
			if (maxInterval == null || maxInterval.compareTo(initialInterval) < 0) {
				throw new IllegalArgumentException("payment.kafka.retry.max-interval must be >= initial-interval");
			}
		}

	}

}
