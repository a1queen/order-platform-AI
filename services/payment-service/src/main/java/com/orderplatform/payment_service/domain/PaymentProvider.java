package com.orderplatform.payment_service.domain;

import java.util.regex.Pattern;

/**
 * Vendor-agnostic payment provider identifier value object matching PostgreSQL {@code VARCHAR(32)}.
 */
public record PaymentProvider(String code) {

	public static final int MAX_LENGTH = 32;

	private static final Pattern CODE_PATTERN = Pattern.compile("^[A-Z][A-Z0-9_]{0,31}$");

	public PaymentProvider {
		if (code == null) {
			throw new PaymentDomainValidationException("PaymentProvider code must not be null");
		}
		if (!CODE_PATTERN.matcher(code).matches()) {
			throw new PaymentDomainValidationException(
					"PaymentProvider code must match ^[A-Z][A-Z0-9_]{0,31}$: " + code
			);
		}
	}

	public static PaymentProvider of(String code) {
		return new PaymentProvider(code);
	}

}
