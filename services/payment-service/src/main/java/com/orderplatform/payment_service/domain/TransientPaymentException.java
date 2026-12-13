package com.orderplatform.payment_service.domain;

/**
 * Base exception for retryable transient payment failures (e.g., provider timeout or temporary unavailability).
 */
public class TransientPaymentException extends PaymentException {

	public TransientPaymentException(String message) {
		super(PaymentFailureCategory.TRANSIENT, message);
	}

	public TransientPaymentException(String message, Throwable cause) {
		super(PaymentFailureCategory.TRANSIENT, message, cause);
	}

}
