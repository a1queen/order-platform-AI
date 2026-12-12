package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxRetryPolicyTest {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");

	@Test
	void computesExponentialBackoffCappedAtMaxDelayWithOverflowSafety() {
		OutboxRetryPolicy policy = new OutboxRetryPolicy(
				10,
				Duration.ofSeconds(1),
				2.0,
				Duration.ofSeconds(60)
		);

		assertThat(policy.computeDelay(1)).isEqualTo(Duration.ofSeconds(1));
		assertThat(policy.computeDelay(2)).isEqualTo(Duration.ofSeconds(2));
		assertThat(policy.computeDelay(3)).isEqualTo(Duration.ofSeconds(4));
		assertThat(policy.computeDelay(4)).isEqualTo(Duration.ofSeconds(8));
		assertThat(policy.computeDelay(5)).isEqualTo(Duration.ofSeconds(16));
		assertThat(policy.computeDelay(6)).isEqualTo(Duration.ofSeconds(32));
		assertThat(policy.computeDelay(7)).isEqualTo(Duration.ofSeconds(60));
		assertThat(policy.computeDelay(8)).isEqualTo(Duration.ofSeconds(60));
		assertThat(policy.computeDelay(10_000)).isEqualTo(Duration.ofSeconds(60));
	}

	@Test
	void transitionsThroughRetriesAndMarksTerminalFailedOnceMaxRetriesExceeded() {
		OutboxRetryPolicy policy = new OutboxRetryPolicy(
				3,
				Duration.ofSeconds(1),
				2.0,
				Duration.ofSeconds(60)
		);
		IllegalStateException error = new IllegalStateException("Broker unavailable");

		OutboxRetryPolicy.FailureDecision first = policy.evaluateFailure(0, error, NOW);
		assertThat(first.exhausted()).isFalse();
		assertThat(first.newRetryCount()).isEqualTo(1);
		assertThat(first.nextAttemptAt()).isEqualTo(NOW.plusSeconds(1));
		assertThat(first.lastError()).isEqualTo("java.lang.IllegalStateException: Broker unavailable");

		OutboxRetryPolicy.FailureDecision second = policy.evaluateFailure(1, error, NOW);
		assertThat(second.exhausted()).isFalse();
		assertThat(second.newRetryCount()).isEqualTo(2);
		assertThat(second.nextAttemptAt()).isEqualTo(NOW.plusSeconds(2));

		OutboxRetryPolicy.FailureDecision third = policy.evaluateFailure(2, error, NOW);
		assertThat(third.exhausted()).isFalse();
		assertThat(third.newRetryCount()).isEqualTo(3);
		assertThat(third.nextAttemptAt()).isEqualTo(NOW.plusSeconds(4));

		OutboxRetryPolicy.FailureDecision fourth = policy.evaluateFailure(3, error, NOW);
		assertThat(fourth.exhausted()).isTrue();
		assertThat(fourth.newRetryCount()).isEqualTo(4);
		assertThat(fourth.nextAttemptAt()).isNull();
		assertThat(fourth.lastError()).isEqualTo("java.lang.IllegalStateException: Broker unavailable");
	}

	@Test
	void transitionsImmediatelyToTerminalFailedWhenMaxRetriesIsZero() {
		OutboxRetryPolicy zeroRetryPolicy = new OutboxRetryPolicy(
				0,
				Duration.ofSeconds(1),
				2.0,
				Duration.ofSeconds(60)
		);

		OutboxRetryPolicy.FailureDecision decision = zeroRetryPolicy.evaluateFailure(
				0,
				new RuntimeException("Immediate failure"),
				NOW
		);

		assertThat(decision.exhausted()).isTrue();
		assertThat(decision.newRetryCount()).isEqualTo(1);
		assertThat(decision.nextAttemptAt()).isNull();
	}

	@Test
	void unwrapsAsyncWrapperExceptionsSanitizesNewlinesAndOmitsStackTrace() {
		TimeoutException root = new TimeoutException("Topic order.events\r\nnot present in metadata");
		OutboxPublishException wrapped = new OutboxPublishException(
				"Timed out waiting for ack",
				new CompletionException(new ExecutionException(root))
		);

		String formatted = OutboxRetryPolicy.formatError(wrapped);

		assertThat(formatted)
				.isEqualTo("java.util.concurrent.TimeoutException: Topic order.events  not present in metadata")
				.doesNotContain("\n")
				.doesNotContain("\r")
				.doesNotContain("\tat ");
	}

	@Test
	void preservesOutboxPublishExceptionMessageWhenUnwrappedCauseHasNullMessage() {
		OutboxPublishException wrapped = new OutboxPublishException(
				"Timed out after 5000 ms waiting for Kafka acknowledgment",
				new TimeoutException()
		);

		String formatted = OutboxRetryPolicy.formatError(wrapped);

		assertThat(formatted)
				.isEqualTo("java.util.concurrent.TimeoutException: Timed out after 5000 ms waiting for Kafka acknowledgment");
	}

	@Test
	void formatsExceptionWithoutMessageAndTruncatesAt1024Characters() {
		assertThat(OutboxRetryPolicy.formatError(new RuntimeException()))
				.isEqualTo("java.lang.RuntimeException");
		assertThat(OutboxRetryPolicy.formatError(new RuntimeException("   ")))
				.isEqualTo("java.lang.RuntimeException");

		String prefix = RuntimeException.class.getName() + ": ";
		int exactPayloadLen = OutboxRetryPolicy.MAX_ERROR_LENGTH - prefix.length();
		String exactMessage = "x".repeat(exactPayloadLen);
		String exactFormatted = OutboxRetryPolicy.formatError(new RuntimeException(exactMessage));
		assertThat(exactFormatted).hasSize(OutboxRetryPolicy.MAX_ERROR_LENGTH);
		assertThat(exactFormatted).doesNotEndWith("...");

		String oversizedMessage = "y".repeat(2500);
		String truncated = OutboxRetryPolicy.formatError(new RuntimeException(oversizedMessage));
		assertThat(truncated).hasSize(OutboxRetryPolicy.MAX_ERROR_LENGTH);
		assertThat(truncated).startsWith(prefix);
		assertThat(truncated).endsWith("...");
	}

	@Test
	void rejectsInvalidRetryPolicyConfiguration() {
		assertThatThrownBy(() -> new OutboxRetryPolicy(-1, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(3, Duration.ZERO, 2.0, Duration.ofSeconds(10)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(3, Duration.ofNanos(500_000), 2.0, Duration.ofSeconds(10)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("at least 1 ms");
		assertThatThrownBy(() -> new OutboxRetryPolicy(3, Duration.ofSeconds(5), 0.5, Duration.ofSeconds(10)))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new OutboxRetryPolicy(3, Duration.ofSeconds(10), 2.0, Duration.ofSeconds(5)))
				.isInstanceOf(IllegalArgumentException.class);
	}

}
