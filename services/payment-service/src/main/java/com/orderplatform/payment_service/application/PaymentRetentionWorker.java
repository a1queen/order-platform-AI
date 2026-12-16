package com.orderplatform.payment_service.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import com.orderplatform.payment_service.application.port.out.PaymentRetentionPort;

public final class PaymentRetentionWorker {

	private static final RetentionResult EMPTY_RESULT = new RetentionResult(0, 0);

	private final PaymentRetentionPort paymentRetentionPort;
	private final Clock clock;
	private final Duration outboxTtl;
	private final Duration processedEventsTtl;
	private final int batchSize;
	private final boolean enabled;

	public PaymentRetentionWorker(
			PaymentRetentionPort paymentRetentionPort,
			Clock clock,
			Duration outboxTtl,
			Duration processedEventsTtl,
			int batchSize,
			boolean enabled
	) {
		this.paymentRetentionPort = Objects.requireNonNull(
				paymentRetentionPort,
				"paymentRetentionPort must not be null"
		);
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
		this.outboxTtl = requirePositive(outboxTtl, "outboxTtl");
		this.processedEventsTtl = requirePositive(processedEventsTtl, "processedEventsTtl");
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
		this.batchSize = batchSize;
		this.enabled = enabled;
	}

	public RetentionResult pruneOnce() {
		if (!enabled) {
			return EMPTY_RESULT;
		}

		Instant now = clock.instant();
		int deletedOutboxEvents = paymentRetentionPort.deletePublishedOutboxBatch(now.minus(outboxTtl), batchSize);
		int deletedProcessedEvents = paymentRetentionPort.deleteProcessedEventsBatch(
				now.minus(processedEventsTtl),
				batchSize
		);
		return new RetentionResult(deletedOutboxEvents, deletedProcessedEvents);
	}

	private static Duration requirePositive(Duration value, String fieldName) {
		Objects.requireNonNull(value, fieldName + " must not be null");
		if (value.isZero() || value.isNegative()) {
			throw new IllegalArgumentException(fieldName + " must be positive");
		}
		return value;
	}

	public record RetentionResult(int outboxDeleted, int processedEventsDeleted) {
	}

}