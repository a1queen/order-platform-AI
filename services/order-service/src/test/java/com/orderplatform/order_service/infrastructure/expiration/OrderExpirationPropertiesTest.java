package com.orderplatform.order_service.infrastructure.expiration;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderExpirationPropertiesTest {

	@Test
	void acceptsConfiguredTtlPollIntervalBatchAndToggles() {
		OrderExpirationProperties properties = new OrderExpirationProperties(
				true,
				false,
				Duration.ofMinutes(15),
				Duration.ofSeconds(2),
				25
		);

		assertThat(properties.enabled()).isTrue();
		assertThat(properties.schedulingEnabled()).isFalse();
		assertThat(properties.ttl()).isEqualTo(Duration.ofMinutes(15));
		assertThat(properties.pollInterval()).isEqualTo(Duration.ofSeconds(2));
		assertThat(properties.batchSize()).isEqualTo(25);
	}

	@Test
	void rejectsNonPositiveDurationsAndBatchSize() {
		assertThatThrownBy(() -> new OrderExpirationProperties(true, true, Duration.ZERO, Duration.ofSeconds(1), 1))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("ttl");

		assertThatThrownBy(() -> new OrderExpirationProperties(
				true,
				true,
				Duration.ofSeconds(1),
				Duration.ofNanos(500_000),
				1
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("pollInterval");

		assertThatThrownBy(() -> new OrderExpirationProperties(
				true,
				true,
				Duration.ofSeconds(1),
				Duration.ofSeconds(1),
				0
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("batchSize");
	}

}