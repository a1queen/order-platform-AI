package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class OutboxPropertiesTest {

	private static final OutboxProperties.Backoff VALID_BACKOFF = new OutboxProperties.Backoff(
			Duration.ofSeconds(1),
			2.0,
			Duration.ofSeconds(60)
	);

	@Test
	void calculatesPerEventSendBudgetAndClaimLeaseIncludingMaxBlockTimeout() {
		OutboxProperties properties = new OutboxProperties(
				"order.events",
				3,
				1,
				true,
				Duration.ofSeconds(1),
				20,
				5,
				Duration.ofSeconds(5),
				Duration.ofSeconds(3),
				VALID_BACKOFF
		);

		assertThat(properties.perEventSendBudget()).isEqualTo(Duration.ofSeconds(8));
		assertThat(properties.claimLease()).isEqualTo(Duration.ofSeconds(190));
	}

	@Test
	void rejectsSubMillisecondDurationsAndInvalidTopicReplicas() {
		Duration subMillis = Duration.ofNanos(500_000);

		assertThatThrownBy(() -> new OutboxProperties(
				"order.events", 3, 0, true, Duration.ofSeconds(1), 20, 5,
				Duration.ofSeconds(5), Duration.ofSeconds(3), VALID_BACKOFF
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("topicReplicas");

		assertThatThrownBy(() -> new OutboxProperties(
				"order.events", 3, 1, true, subMillis, 20, 5,
				Duration.ofSeconds(5), Duration.ofSeconds(3), VALID_BACKOFF
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("pollInterval");

		assertThatThrownBy(() -> new OutboxProperties(
				"order.events", 3, 1, true, Duration.ofSeconds(1), 20, 5,
				subMillis, Duration.ofSeconds(3), VALID_BACKOFF
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("sendTimeout");

		assertThatThrownBy(() -> new OutboxProperties(
				"order.events", 3, 1, true, Duration.ofSeconds(1), 20, 5,
				Duration.ofSeconds(5), subMillis, VALID_BACKOFF
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("maxBlockTimeout");

		assertThatThrownBy(() -> new OutboxProperties.Backoff(subMillis, 2.0, Duration.ofSeconds(60)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("initialDelay");

		@SuppressWarnings("unchecked")
		KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
		assertThatThrownBy(() -> new KafkaOutboxEventSender(template, subMillis))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("sendTimeout");
	}

}
