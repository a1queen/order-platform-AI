package com.orderplatform.payment_service.domain;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MoneyTest {

	@Test
	void normalizesValidAmountsToScaleFourAndPreservesCurrency() {
		Money wholeUnits = Money.of(new BigDecimal("25"), "PLN");
		assertThat(wholeUnits.amount()).isEqualByComparingTo("25.0000");
		assertThat(wholeUnits.amount().scale()).isEqualTo(4);
		assertThat(wholeUnits.currency()).isEqualTo("PLN");

		Money twoDecimals = Money.of(new BigDecimal("19.99"), "EUR");
		assertThat(twoDecimals.amount()).isEqualTo(new BigDecimal("19.9900"));
		assertThat(twoDecimals.currency()).isEqualTo("EUR");

		Money minPositive = Money.of(new BigDecimal("0.0001"), "USD");
		assertThat(minPositive.amount()).isEqualTo(new BigDecimal("0.0001"));

		Money maxNumeric19Scale4 = Money.of(new BigDecimal("999999999999999.9999"), "GBP");
		assertThat(maxNumeric19Scale4.amount()).isEqualTo(new BigDecimal("999999999999999.9999"));

		Money scientificWithinBounds = Money.of(new BigDecimal("1E+5"), "JPY");
		assertThat(scientificWithinBounds.amount()).isEqualTo(new BigDecimal("100000.0000"));
	}

	@Test
	void rejectsNullZeroAndNegativeAmounts() {
		assertThatThrownBy(() -> Money.of(null, "PLN"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("amount must not be null");

		assertThatThrownBy(() -> Money.of(BigDecimal.ZERO, "PLN"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("greater than 0");

		assertThatThrownBy(() -> Money.of(new BigDecimal("0.0000"), "PLN"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("greater than 0");

		assertThatThrownBy(() -> Money.of(new BigDecimal("-0.0001"), "PLN"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("greater than 0");
	}

	@Test
	void rejectsScaleGreaterThanFourAndValuesAboveNumeric19Scale4Bounds() {
		assertThatThrownBy(() -> Money.of(new BigDecimal("10.12345"), "EUR"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("at most 4 decimal places");

		assertThatThrownBy(() -> Money.of(new BigDecimal("10.50000"), "EUR"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("at most 4 decimal places");

		assertThatThrownBy(() -> Money.of(new BigDecimal("1000000000000000.0000"), "EUR"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("exceeds maximum allowed value");
	}

	@Test
	void rejectsExtremeBigDecimalExponentsInConstantTimeWithoutExpandingDigits() {
		BigDecimal hugePositiveExponent = new BigDecimal("1E+1000000000");
		BigDecimal hugeNegativeExponent = new BigDecimal("1E-1000000000");

		assertThatThrownBy(() -> Money.of(hugePositiveExponent, "USD"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("exceeds maximum allowed value");

		assertThatThrownBy(() -> Money.of(hugeNegativeExponent, "USD"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("at most 4 decimal places");
	}

	@ParameterizedTest
	@ValueSource(strings = {"", "   ", "pln", "Pln", " PLN", "PLN ", "EU", "EURO", "123", "ZZZ", "X00"})
	void rejectsInvalidIso4217CurrencyCodes(String invalidCurrency) {
		assertThat(Money.isValidCurrency(invalidCurrency)).isFalse();
		assertThatThrownBy(() -> Money.of(new BigDecimal("10.0000"), invalidCurrency))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("ISO-4217");
	}

	@Test
	void rejectsNullCurrency() {
		assertThat(Money.isValidCurrency(null)).isFalse();
		assertThatThrownBy(() -> Money.of(new BigDecimal("10.0000"), null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("ISO-4217");
	}

}
