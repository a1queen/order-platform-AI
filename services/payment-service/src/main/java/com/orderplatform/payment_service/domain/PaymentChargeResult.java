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
		DomainValidation.requireTrimmedText(
				"providerReference",
				providerReference,
				Payment.MAX_PROVIDER_REFERENCE_LENGTH
		);
	}

}
