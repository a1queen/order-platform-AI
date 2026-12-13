package com.orderplatform.payment_service.domain;

/**
 * Immutable successful charge outcome returned by an outbound payment provider strategy.
 */
public record PaymentChargeResult(
		PaymentProvider provider,
		String providerReference
) {

	public PaymentChargeResult {
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		if (providerReference == null || providerReference.isBlank()) {
			throw new PaymentDomainValidationException("providerReference must not be null or blank");
		}
		if (!providerReference.strip().equals(providerReference)) {
			throw new PaymentDomainValidationException(
					"providerReference must not contain leading or trailing whitespace"
			);
		}
		if (providerReference.length() > Payment.MAX_PROVIDER_REFERENCE_LENGTH) {
			throw new PaymentDomainValidationException(
					"providerReference must not exceed " + Payment.MAX_PROVIDER_REFERENCE_LENGTH + " characters"
			);
		}
	}

}
