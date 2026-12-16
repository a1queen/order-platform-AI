package com.orderplatform.order_service.infrastructure.retention;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderRetentionPropertiesTest {

	@Test
	void acceptsSeparateTtlsAndSchedulingConfiguration() {
		OrderRetentionProperties properties = new OrderRetentionProperties(
				true,
				false,
				Duration.ofDays(30),
				Duration.ofDays(8),
				Duration.ofHours(1),
				500
		);

		assertThat(properties.enabled()).isTrue();
		assertThat(properties.schedulingEnabled()).isFalse();
		assertThat(properties.outboxTtl()).isEqualTo(Duration.ofDays(30));
		assertThat(properties.processedEventsTtl()).isEqualTo(Duration.ofDays(8));
		assertThat(properties.pollInterval()).isEqualTo(Duration.ofHours(1));
		assertThat(properties.batchSize()).isEqualTo(500);
	}

	@Test
	void rejectsProcessedEventRetentionBelowEightDays() {
		assertThatThrownBy(() -> new OrderRetentionProperties(
				true,
				true,
				Duration.ofDays(30),
				Duration.ofDays(7),
				Duration.ofHours(1),
				500
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("at least 8 days");
	}

}