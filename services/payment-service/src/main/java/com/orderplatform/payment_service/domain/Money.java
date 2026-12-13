package com.orderplatform.payment_service.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Currency;
import java.util.regex.Pattern;

/**
 * Immutable positive monetary amount paired with a validated 3-letter uppercase ISO-4217 currency code.
 * <p>
 * Amount validation runs in O(1) without expanding extreme {@link BigDecimal} exponents and normalizes to scale 4
 * to match PostgreSQL {@code NUMERIC(19, 4)} and {@code order-created.v1.schema.json}.
 */
public record Money(BigDecimal amount, String currency) {

	public static final int MAX_SCALE = 4;
	public static final BigDecimal MAX_AMOUNT = new BigDecimal("999999999999999.9999");

	private static final Pattern CURRENCY_PATTERN = Pattern.compile("^[A-Z]{3}$");

	public Money {
		amount = normalizeAmount(amount);
		if (!isValidCurrency(currency)) {
			throw new PaymentDomainValidationException(
					"currency must be a valid 3-letter uppercase ISO-4217 code: " + currency
			);
		}
	}

	public static Money of(BigDecimal amount, String currency) {
		return new Money(amount, currency);
	}

	public static boolean isValidCurrency(String currency) {
		if (currency == null || !CURRENCY_PATTERN.matcher(currency).matches()) {
			return false;
		}
		try {
			Currency.getInstance(currency);
			return true;
		}
		catch (IllegalArgumentException ex) {
			return false;
		}
	}

	private static BigDecimal normalizeAmount(BigDecimal value) {
		if (value == null) {
			throw new PaymentDomainValidationException("amount must not be null");
		}
		if (value.signum() <= 0) {
			throw new PaymentDomainValidationException("amount must be greater than 0");
		}
		if (value.scale() > MAX_SCALE) {
			throw new PaymentDomainValidationException(
					"amount must have at most " + MAX_SCALE + " decimal places"
			);
		}
		if (value.compareTo(MAX_AMOUNT) > 0) {
			throw new PaymentDomainValidationException(
					"amount exceeds maximum allowed value of " + MAX_AMOUNT.toPlainString()
			);
		}
		return value.setScale(MAX_SCALE, RoundingMode.UNNECESSARY);
	}

}
