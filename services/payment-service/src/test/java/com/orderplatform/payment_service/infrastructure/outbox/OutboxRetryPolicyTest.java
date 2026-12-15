package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxRetryPolicyTest {

	private static final Instant NOW = Instant.parse("2026-06-01T12:00:00.123456789Z");

	@Test
	void computesExponentialBackoffAndCapsItAtConfiguredMaximum() {
		OutboxRetryPolicy policy = policy(5);

		assertThat(policy.computeDelay(1)).isEqualTo(Duration.ofSeconds(1));
		assertThat(policy.computeDelay(2)).isEqualTo(Duration.ofSeconds(2));
		assertThat(policy.computeDelay(3)).isEqualTo(Duration.ofSeconds(4));
		assertThat(policy.computeDelay(6)).isEqualTo(Duration.ofSeconds(32));
		assertThat(policy.computeDelay(7)).isEqualTo(Duration.ofSeconds(60));
		assertThat(policy.computeDelay(10_000)).isEqualTo(Duration.ofSeconds(60));
	}

	@Test
	void schedulesFiveRetriesAndMarksSixthFailedSendTerminal() {
		OutboxRetryPolicy policy = policy(5);
		OutboxPublishException failure = new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT);

		OutboxRetryPolicy.FailureDecision first = policy.evaluateFailure(0, failure, NOW);
		assertThat(first.exhausted()).isFalse();
		assertThat(first.newRetryCount()).isEqualTo(1);
		assertThat(first.nextAttemptAt()).isEqualTo(Instant.parse("2026-06-01T12:00:01.123456Z"));
		assertThat(first.lastError()).isEqualTo("ACK_TIMEOUT");

		OutboxRetryPolicy.FailureDecision terminal = policy.evaluateFailure(5, failure, NOW);
		assertThat(terminal.exhausted()).isTrue();
		assertThat(terminal.newRetryCount()).isEqualTo(6);
		assertThat(terminal.nextAttemptAt()).isNull();
		assertThat(terminal.lastError()).isEqualTo("ACK_TIMEOUT");
	}

	@Test
	void unknownFailuresDiscardUnsafeMessagesAndCauses() {
		String sensitive = "987.6543 EUR {\"amount\":\"987.6543\"}";
		RuntimeException failure = new RuntimeException(sensitive, new IllegalStateException(sensitive));

		assertThat(OutboxRetryPolicy.formatError(failure))
				.isEqualTo("SEND_FAILED")
				.doesNotContain(sensitive, "987.6543", "EUR");
		assertThat(OutboxRetryPolicy.MAX_ERROR_LENGTH).isGreaterThanOrEqualTo(
				OutboxRetryPolicy.formatError(failure).length()
		);
	}

	@Test
	void rejectsInvalidConfigurationAndRetryCounts() {
		assertThatThrownBy(() -> new OutboxRetryPolicy(-1, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(60)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(5, Duration.ZERO, 2.0, Duration.ofSeconds(60)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(5, Duration.ofSeconds(1), 0.5, Duration.ofSeconds(60)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(5, Duration.ofSeconds(2), 2.0, Duration.ofSeconds(1)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> policy(5).computeDelay(0)).isInstanceOf(IllegalArgumentException.class);
	}

	private static OutboxRetryPolicy policy(int maxRetries) {
		return new OutboxRetryPolicy(maxRetries, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(60));
	}

}