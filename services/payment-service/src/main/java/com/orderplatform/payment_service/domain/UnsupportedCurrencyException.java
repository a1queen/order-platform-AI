package com.orderplatform.payment_service.domain;

/**
 * Thrown when no payment provider strategy is registered for a valid ISO-4217 currency (non-retryable).
 * <p>
 * Orders failing with this exception must be routed immediately to {@code order.events.dlt} without creating
 * a {@code payments} row.
 */
public final class UnsupportedCurrencyException extends PermanentPaymentException {

	private final String currency;

	public UnsupportedCurrencyException(String currency) {
		super("No payment provider strategy configured for currency: " + requireCurrency(currency));
		this.currency = currency;
	}

	private static String requireCurrency(String currency) {
		if (currency == null || currency.isBlank() || !currency.strip().equals(currency)) {
			throw new PaymentDomainValidationException(
					"currency must not be null, blank, or contain leading/trailing whitespace"
			);
		}
		return currency;
	}

	public String currency() {
		return currency;
	}

}
