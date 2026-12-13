package com.orderplatform.payment_service.domain;

/**
 * Thrown when a selected payment provider encounters a transient, retryable fault (e.g., timeout or HTTP 503).
 */
public final class TransientPaymentProviderException extends TransientPaymentException {

	private final PaymentProvider provider;

	public TransientPaymentProviderException(PaymentProvider provider, String message) {
		super(requireMessage(message));
		this.provider = requireProvider(provider);
	}

	public TransientPaymentProviderException(PaymentProvider provider, String message, Throwable cause) {
		super(requireMessage(message), cause);
		this.provider = requireProvider(provider);
	}

	private static PaymentProvider requireProvider(PaymentProvider provider) {
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		return provider;
	}

	private static String requireMessage(String message) {
		if (message == null || message.isBlank()) {
			throw new PaymentDomainValidationException("message must not be null or blank");
		}
		return message;
	}

	public PaymentProvider provider() {
		return provider;
	}

}
