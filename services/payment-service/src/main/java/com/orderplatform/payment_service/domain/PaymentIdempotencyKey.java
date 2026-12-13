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
		if (value == null || value.isBlank()) {
			throw new PaymentDomainValidationException("PaymentIdempotencyKey value must not be null or blank");
		}
		if (!value.strip().equals(value)) {
			throw new PaymentDomainValidationException(
					"PaymentIdempotencyKey value must not contain leading or trailing whitespace"
			);
		}
		if (value.length() > MAX_LENGTH) {
			throw new PaymentDomainValidationException(
					"PaymentIdempotencyKey value must not exceed " + MAX_LENGTH + " characters"
			);
		}
	}

	public static PaymentIdempotencyKey forOrder(UUID orderId) {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		return new PaymentIdempotencyKey(orderId.toString());
	}

}
