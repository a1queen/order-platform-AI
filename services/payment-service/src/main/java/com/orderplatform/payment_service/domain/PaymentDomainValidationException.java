package com.orderplatform.payment_service.domain;

/**
 * Thrown when a payment domain invariant is violated (non-retryable).
 */
public final class PaymentDomainValidationException extends PermanentPaymentException {

	public PaymentDomainValidationException(String message) {
		super(message);
	}

	public PaymentDomainValidationException(String message, Throwable cause) {
		super(message, cause);
	}

}
