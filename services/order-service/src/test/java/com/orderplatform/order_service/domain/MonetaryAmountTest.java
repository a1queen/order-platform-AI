package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class MonetaryAmountTest {

	@ParameterizedTest
	@ValueSource(strings = { "0.0001", "10", "10.25", "1E+5", "999999999999999.9999" })
	void validateReturnsEmptyListForValidAmounts(String amount) {
		assertThat(MonetaryAmount.validate(new BigDecimal(amount))).isEmpty();
	}

	@ParameterizedTest
	@ValueSource(strings = { "0", "0.0000", "-0.01", "-100" })
	void validateRejectsNonPositiveAmounts(String amount) {
		assertThat(MonetaryAmount.validate(new BigDecimal(amount)))
				.containsExactly("must be greater than 0");
	}

	@ParameterizedTest
	@ValueSource(strings = { "10.12345", "10.00000", "0.00001", "1E-5", "1E-1000000000" })
	void validateRejectsScaleGreaterThanFourInConstantTime(String amount) {
		BigDecimal value = new BigDecimal(amount);

		assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
				assertThat(MonetaryAmount.validate(value))
						.containsExactly("must have at most 4 decimal places"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "1000000000000000", "1000000000000000.0000", "1E+1000000000", "1E+2147483647" })
	void validateRejectsAmountsExceedingMaxInConstantTime(String amount) {
		BigDecimal value = new BigDecimal(amount);

		assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
				assertThat(MonetaryAmount.validate(value))
						.containsExactly("must be at most 999999999999999.9999"));
	}

	@Test
	void validatePreservesViolationOrderWhenMultipleRulesFail() {
		assertThat(MonetaryAmount.validate(new BigDecimal("0.00000")))
				.containsExactly("must be greater than 0", "must have at most 4 decimal places");

		assertThat(MonetaryAmount.validate(new BigDecimal("-1.12345")))
				.containsExactly("must be greater than 0", "must have at most 4 decimal places");

		assertThat(MonetaryAmount.validate(new BigDecimal("1000000000000000.12345")))
				.containsExactly(
						"must have at most 4 decimal places",
						"must be at most 999999999999999.9999"
				);
	}

	@Test
	void validateRejectsNull() {
		assertThatThrownBy(() -> MonetaryAmount.validate(null))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("value must not be null");
	}

	@Test
	void validateReturnsUnmodifiableLists() {
		List<String> validResult = MonetaryAmount.validate(new BigDecimal("10.00"));
		List<String> invalidResult = MonetaryAmount.validate(BigDecimal.ZERO);

		assertThatThrownBy(() -> validResult.add("unexpected"))
				.isInstanceOf(UnsupportedOperationException.class);
		assertThatThrownBy(() -> invalidResult.add("unexpected"))
				.isInstanceOf(UnsupportedOperationException.class);
	}

	@Test
	void normalizeScalesValidValuesAndRejectsInvalidInputs() {
		BigDecimal normalized = MonetaryAmount.normalize(new BigDecimal("10.25"));
		assertThat(normalized).isEqualTo(new BigDecimal("10.2500"));
		assertThat(normalized.scale()).isEqualTo(4);

		BigDecimal exponentNormalized = MonetaryAmount.normalize(new BigDecimal("1E+5"));
		assertThat(exponentNormalized).isEqualTo(new BigDecimal("100000.0000"));
		assertThat(exponentNormalized.scale()).isEqualTo(4);

		assertThatThrownBy(() -> MonetaryAmount.normalize(null))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("value must not be null");
		assertThatThrownBy(() -> MonetaryAmount.normalize(BigDecimal.ZERO))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("Monetary amount must be greater than 0");
		assertThatThrownBy(() -> MonetaryAmount.normalize(new BigDecimal("1.12345")))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("Monetary amount must have at most 4 decimal places");
		assertThatThrownBy(() -> MonetaryAmount.normalize(new BigDecimal("1000000000000000")))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("Monetary amount exceeds maximum allowed value of 999999999999999.9999");
	}

}
