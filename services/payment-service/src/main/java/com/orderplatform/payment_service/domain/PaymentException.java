package com.orderplatform.payment_service.domain;

import java.util.Objects;

/**
 * Base runtime exception for all payment domain and payment provider failures.
 */
public abstract class PaymentException extends RuntimeException {

	private final PaymentFailureCategory category;

	protected PaymentException(PaymentFailureCategory category, String message) {
		super(Objects.requireNonNull(message, "message must not be null"));
		this.category = Objects.requireNonNull(category, "category must not be null");
	}

	protected PaymentException(PaymentFailureCategory category, String message, Throwable cause) {
		super(Objects.requireNonNull(message, "message must not be null"), cause);
		this.category = Objects.requireNonNull(category, "category must not be null");
	}

	public final PaymentFailureCategory category() {
		return category;
	}

	public final boolean isRetryable() {
		return category == PaymentFailureCategory.TRANSIENT;
	}

}
