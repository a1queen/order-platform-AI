package com.orderplatform.payment_service.domain;

import java.util.UUID;

/**
 * External idempotency key passed to outbound payment provider adapters to prevent double-charging across retries.
 * <p>
 * {@code orderId} is the 1:1 business payment key ({@link #forOrder(UUID)}), whereas {@code eventId} is the consumed
 * Kafka event deduplication key tracked in {@code processed_events}.
 */
public record PaymentIdempotencyKey(String value) {

	public static final int MAX_LENGTH = 128;

	public PaymentIdempotencyKey {
		DomainValidation.requireTrimmedText("PaymentIdempotencyKey value", value, MAX_LENGTH);
	}

	public static PaymentIdempotencyKey forOrder(UUID orderId) {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		return new PaymentIdempotencyKey(orderId.toString());
	}

}
