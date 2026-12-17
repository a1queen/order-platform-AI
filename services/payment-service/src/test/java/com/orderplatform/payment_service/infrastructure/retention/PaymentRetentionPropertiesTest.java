package com.orderplatform.payment_service.infrastructure.retention;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentRetentionPropertiesTest {

	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
			.withUserConfiguration(RetentionPropertiesConfiguration.class);

	@Test
	void bindsOrderAlignedDefaults() {
		contextRunner.run(context -> {
			assertThat(context).hasNotFailed();
			PaymentRetentionProperties properties = context.getBean(PaymentRetentionProperties.class);
			assertThat(properties.enabled()).isTrue();
			assertThat(properties.schedulingEnabled()).isTrue();
			assertThat(properties.outboxTtl()).isEqualTo(Duration.ofDays(30));
			assertThat(properties.processedEventsTtl()).isEqualTo(Duration.ofDays(8));
			assertThat(properties.pollInterval()).isEqualTo(Duration.ofHours(1));
			assertThat(properties.batchSize()).isEqualTo(1000);
		});
	}

	@Test
	void bindsSeparateTtlsAndSchedulingToggles() {
		contextRunner
				.withPropertyValues(
						"payment.retention.enabled=false",
						"payment.retention.scheduling-enabled=false",
						"payment.retention.outbox-ttl=14d",
						"payment.retention.processed-events-ttl=9d",
						"payment.retention.poll-interval=2m",
						"payment.retention.batch-size=250"
				)
				.run(context -> {
					assertThat(context).hasNotFailed();
					PaymentRetentionProperties properties = context.getBean(PaymentRetentionProperties.class);
					assertThat(properties.enabled()).isFalse();
					assertThat(properties.schedulingEnabled()).isFalse();
					assertThat(properties.outboxTtl()).isEqualTo(Duration.ofDays(14));
					assertThat(properties.processedEventsTtl()).isEqualTo(Duration.ofDays(9));
					assertThat(properties.pollInterval()).isEqualTo(Duration.ofMinutes(2));
					assertThat(properties.batchSize()).isEqualTo(250);
				});
	}

	@Test
	void rejectsProcessedEventRetentionBelowEightDays() {
		assertThatThrownBy(() -> new PaymentRetentionProperties(
				true,
				true,
				Duration.ofDays(30),
				Duration.ofDays(7),
				Duration.ofHours(1),
				1000
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("at least 8 days");
	}

	@Test
	void rejectsNonPositiveDurationsAndBatchSize() {
		assertThatThrownBy(() -> new PaymentRetentionProperties(
				true,
				true,
				Duration.ZERO,
				Duration.ofDays(8),
				Duration.ofHours(1),
				1000
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("outboxTtl");

		assertThatThrownBy(() -> new PaymentRetentionProperties(
				true,
				true,
				Duration.ofDays(30),
				Duration.ofDays(8),
				Duration.ofNanos(500_000),
				1000
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("pollInterval");

		assertThatThrownBy(() -> new PaymentRetentionProperties(
				true,
				true,
				Duration.ofDays(30),
				Duration.ofDays(8),
				Duration.ofHours(1),
				0
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("batchSize");
	}

	@Configuration(proxyBeanMethods = false)
	@EnableConfigurationProperties(PaymentRetentionProperties.class)
	static class RetentionPropertiesConfiguration {
	}

}