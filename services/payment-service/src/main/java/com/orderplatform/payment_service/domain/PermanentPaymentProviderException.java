package com.orderplatform.payment_service.domain;

/**
 * Thrown when a selected payment provider permanently declines or rejects a payment (non-retryable).
 * <p>
 * Carries {@link PaymentProvider}, validated {@code failureReason}, and optional {@code providerReference} so the
 * consumer use case can persist a {@link PaymentStatus#FAILED} {@link Payment} directly alongside {@code ProcessedEvent}.
 */
public final class PermanentPaymentProviderException extends PermanentPaymentException {

	private final PaymentProvider provider;
	private final String failureReason;
	private final String providerReference;

	public PermanentPaymentProviderException(PaymentProvider provider, String failureReason) {
		this(provider, failureReason, null, null);
	}

	public PermanentPaymentProviderException(
			PaymentProvider provider,
			String failureReason,
			String providerReference
	) {
		this(provider, failureReason, providerReference, null);
	}

	public PermanentPaymentProviderException(
			PaymentProvider provider,
			String failureReason,
			String providerReference,
			Throwable cause
	) {
		super(
				DomainValidation.requireTrimmedText(
						"failureReason",
						failureReason,
						Payment.MAX_FAILURE_REASON_LENGTH
				),
				cause
		);
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		this.provider = provider;
		this.failureReason = failureReason;
		this.providerReference = DomainValidation.validateOptionalTrimmedText(
				"providerReference",
				providerReference,
				Payment.MAX_PROVIDER_REFERENCE_LENGTH
		);
	}

	public PaymentProvider provider() {
		return provider;
	}

	public String failureReason() {
		return failureReason;
	}

	public String providerReference() {
		return providerReference;
	}

}
