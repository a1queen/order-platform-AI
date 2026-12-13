package com.orderplatform.payment_service.domain;

/**
 * Base exception for non-retryable permanent payment domain or provider failures.
 */
public class PermanentPaymentException extends PaymentException {

	public PermanentPaymentException(String message) {
		super(PaymentFailureCategory.PERMANENT, message);
	}

	public PermanentPaymentException(String message, Throwable cause) {
		super(PaymentFailureCategory.PERMANENT, message, cause);
	}

}
