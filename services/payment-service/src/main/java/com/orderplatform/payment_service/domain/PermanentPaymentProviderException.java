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
		super(validateFailureReason(failureReason), cause);
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		this.provider = provider;
		this.failureReason = failureReason;
		this.providerReference = validateOptionalProviderReference(providerReference);
	}

	private static String validateFailureReason(String failureReason) {
		if (failureReason == null || failureReason.isBlank()) {
			throw new PaymentDomainValidationException("failureReason must not be null or blank");
		}
		if (!failureReason.strip().equals(failureReason)) {
			throw new PaymentDomainValidationException("failureReason must not contain leading or trailing whitespace");
		}
		if (failureReason.length() > Payment.MAX_FAILURE_REASON_LENGTH) {
			throw new PaymentDomainValidationException(
					"failureReason must not exceed " + Payment.MAX_FAILURE_REASON_LENGTH + " characters"
			);
		}
		return failureReason;
	}

	private static String validateOptionalProviderReference(String providerReference) {
		if (providerReference == null) {
			return null;
		}
		if (providerReference.isBlank() || !providerReference.strip().equals(providerReference)) {
			throw new PaymentDomainValidationException(
					"providerReference must not be blank or contain leading/trailing whitespace"
			);
		}
		if (providerReference.length() > Payment.MAX_PROVIDER_REFERENCE_LENGTH) {
			throw new PaymentDomainValidationException(
					"providerReference must not exceed " + Payment.MAX_PROVIDER_REFERENCE_LENGTH + " characters"
			);
		}
		return providerReference;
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
