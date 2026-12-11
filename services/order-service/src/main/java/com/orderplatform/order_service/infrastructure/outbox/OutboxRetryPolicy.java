package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

public final class OutboxRetryPolicy {

	public static final int MAX_ERROR_LENGTH = 1024;

	private static final String TRUNCATION_SUFFIX = "...";

	private final int maxRetries;
	private final Duration baseDelay;
	private final double multiplier;
	private final Duration maxDelay;

	public OutboxRetryPolicy(
			int maxRetries,
			Duration baseDelay,
			double multiplier,
			Duration maxDelay
	) {
		if (maxRetries < 0) {
			throw new IllegalArgumentException("maxRetries must be >= 0");
		}
		Objects.requireNonNull(baseDelay, "baseDelay must not be null");
		if (baseDelay.isZero() || baseDelay.isNegative()) {
			throw new IllegalArgumentException("baseDelay must be positive");
		}
		if (!Double.isFinite(multiplier) || multiplier < 1.0) {
			throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
		}
		Objects.requireNonNull(maxDelay, "maxDelay must not be null");
		if (maxDelay.compareTo(baseDelay) < 0) {
			throw new IllegalArgumentException("maxDelay must be >= baseDelay");
		}
		this.maxRetries = maxRetries;
		this.baseDelay = baseDelay;
		this.multiplier = multiplier;
		this.maxDelay = maxDelay;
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

	public FailureDecision evaluateFailure(int currentRetryCount, Throwable error, Instant now) {
		if (currentRetryCount < 0) {
			throw new IllegalArgumentException("currentRetryCount must be >= 0");
		}
		Objects.requireNonNull(error, "error must not be null");
		Objects.requireNonNull(now, "now must not be null");

		int newRetryCount = Math.addExact(currentRetryCount, 1);
		String formattedError = formatError(error);

		if (newRetryCount > maxRetries) {
			return FailureDecision.terminalFailure(newRetryCount, formattedError);
		}

		Duration delay = computeDelay(newRetryCount);
		Instant nextAttemptAt = now.truncatedTo(ChronoUnit.MICROS).plus(delay).truncatedTo(ChronoUnit.MICROS);
		return FailureDecision.retry(newRetryCount, nextAttemptAt, formattedError);
	}

	public Duration computeDelay(int newRetryCount) {
		if (newRetryCount < 1) {
			throw new IllegalArgumentException("newRetryCount must be >= 1");
		}

		long baseMillis = baseDelay.toMillis();
		long maxMillis = maxDelay.toMillis();
		if (baseMillis >= maxMillis || newRetryCount == 1 || multiplier == 1.0) {
			return Duration.ofMillis(Math.min(baseMillis, maxMillis));
		}

		double factor = Math.pow(multiplier, newRetryCount - 1);
		if (!Double.isFinite(factor)) {
			return maxDelay;
		}
		double scaledMillis = baseMillis * factor;
		if (!Double.isFinite(scaledMillis) || scaledMillis >= maxMillis) {
			return maxDelay;
		}
		return Duration.ofMillis(Math.min(maxMillis, Math.round(scaledMillis)));
	}

	public static String formatError(Throwable error) {
		Objects.requireNonNull(error, "error must not be null");
		Throwable root = unwrap(error);

		String className = root.getClass().getName();
		String rawMessage = root.getMessage();
		String singleLineMessage = sanitizeMessage(rawMessage);

		String combined = singleLineMessage.isEmpty()
				? className
				: className + ": " + singleLineMessage;

		if (combined.length() <= MAX_ERROR_LENGTH) {
			return combined;
		}
		return combined.substring(0, MAX_ERROR_LENGTH - TRUNCATION_SUFFIX.length()) + TRUNCATION_SUFFIX;
	}

	private static Throwable unwrap(Throwable error) {
		Throwable current = error;
		while ((current instanceof ExecutionException
				|| current instanceof CompletionException
				|| current instanceof OutboxPublishException)
				&& current.getCause() != null
				&& current.getCause() != current) {
			current = current.getCause();
		}
		return current;
	}

	private static String sanitizeMessage(String rawMessage) {
		if (rawMessage == null || rawMessage.isBlank()) {
			return "";
		}
		return rawMessage.replace('\r', ' ').replace('\n', ' ').trim();
	}

	public record FailureDecision(
			boolean exhausted,
			int newRetryCount,
			Instant nextAttemptAt,
			String lastError
	) {

		public static FailureDecision retry(int newRetryCount, Instant nextAttemptAt, String lastError) {
			return new FailureDecision(
					false,
					newRetryCount,
					Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null"),
					Objects.requireNonNull(lastError, "lastError must not be null")
			);
		}

		public static FailureDecision terminalFailure(int newRetryCount, String lastError) {
			return new FailureDecision(
					true,
					newRetryCount,
					null,
					Objects.requireNonNull(lastError, "lastError must not be null")
			);
		}

	}

}
