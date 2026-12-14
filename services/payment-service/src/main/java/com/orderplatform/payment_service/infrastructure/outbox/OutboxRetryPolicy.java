package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

public final class OutboxRetryPolicy {

	public static final int MAX_ERROR_LENGTH = 1024;

	private final int maxRetries;
	private final Duration initialDelay;
	private final double multiplier;
	private final Duration maxDelay;

	public OutboxRetryPolicy(int maxRetries, Duration initialDelay, double multiplier, Duration maxDelay) {
		if (maxRetries < 0) {
			throw new IllegalArgumentException("maxRetries must be >= 0");
		}
		this.initialDelay = Objects.requireNonNull(initialDelay, "initialDelay must not be null");
		if (initialDelay.compareTo(Duration.ofMillis(1)) < 0) {
			throw new IllegalArgumentException("initialDelay must be at least 1 ms");
		}
		if (!Double.isFinite(multiplier) || multiplier < 1.0) {
			throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
		}
		this.maxDelay = Objects.requireNonNull(maxDelay, "maxDelay must not be null");
		if (maxDelay.compareTo(initialDelay) < 0) {
			throw new IllegalArgumentException("maxDelay must be >= initialDelay");
		}
		this.maxRetries = maxRetries;
		this.multiplier = multiplier;
	}

	public static OutboxRetryPolicy from(OutboxProperties properties) {
		Objects.requireNonNull(properties, "properties must not be null");
		OutboxProperties.Backoff backoff = properties.backoff();
		return new OutboxRetryPolicy(
				properties.maxRetries(),
				backoff.initialDelay(),
				backoff.multiplier(),
				backoff.maxDelay()
		);
	}

	public FailureDecision evaluateFailure(int currentRetryCount, Throwable failure, Instant now) {
		if (currentRetryCount < 0) {
			throw new IllegalArgumentException("currentRetryCount must be >= 0");
		}
		Objects.requireNonNull(failure, "failure must not be null");
		Objects.requireNonNull(now, "now must not be null");

		int newRetryCount = Math.addExact(currentRetryCount, 1);
		String safeError = formatError(failure);
		if (newRetryCount > maxRetries) {
			return FailureDecision.terminalFailure(newRetryCount, safeError);
		}

		Instant retryAt = now.truncatedTo(ChronoUnit.MICROS)
				.plus(computeDelay(newRetryCount))
				.truncatedTo(ChronoUnit.MICROS);
		return FailureDecision.retry(newRetryCount, retryAt, safeError);
	}

	public Duration computeDelay(int newRetryCount) {
		if (newRetryCount < 1) {
			throw new IllegalArgumentException("newRetryCount must be >= 1");
		}
		long initialMillis = initialDelay.toMillis();
		long maxMillis = maxDelay.toMillis();
		if (initialMillis >= maxMillis || newRetryCount == 1 || multiplier == 1.0) {
			return Duration.ofMillis(Math.min(initialMillis, maxMillis));
		}
		double factor = Math.pow(multiplier, newRetryCount - 1);
		double delayMillis = initialMillis * factor;
		if (!Double.isFinite(factor) || !Double.isFinite(delayMillis) || delayMillis >= maxMillis) {
			return maxDelay;
		}
		return Duration.ofMillis(Math.min(maxMillis, Math.round(delayMillis)));
	}

	public static String formatError(Throwable failure) {
		Objects.requireNonNull(failure, "failure must not be null");
		if (failure instanceof OutboxPublishException publishException) {
			return publishException.code().name();
		}
		return OutboxPublishException.Code.SEND_FAILED.name();
	}

	public record FailureDecision(boolean exhausted, int newRetryCount, Instant nextAttemptAt, String lastError) {

		public FailureDecision {
			if (newRetryCount < 1) {
				throw new IllegalArgumentException("newRetryCount must be >= 1");
			}
			Objects.requireNonNull(lastError, "lastError must not be null");
			if (lastError.length() > MAX_ERROR_LENGTH) {
				throw new IllegalArgumentException("lastError must not exceed " + MAX_ERROR_LENGTH + " characters");
			}
			if (exhausted && nextAttemptAt != null) {
				throw new IllegalArgumentException("terminal failure must not have nextAttemptAt");
			}
			if (!exhausted && nextAttemptAt == null) {
				throw new IllegalArgumentException("retry must have nextAttemptAt");
			}
		}

		public static FailureDecision retry(int newRetryCount, Instant nextAttemptAt, String lastError) {
			return new FailureDecision(false, newRetryCount, nextAttemptAt, lastError);
		}

		public static FailureDecision terminalFailure(int newRetryCount, String lastError) {
			return new FailureDecision(true, newRetryCount, null, lastError);
		}

	}

}