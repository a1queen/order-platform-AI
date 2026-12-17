package com.orderplatform.payment_service.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DomainValidationTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-4222-8222-222222222222");
	private static final Money MONEY = Money.of(new BigDecimal("49.9900"), "PLN");
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");
	private static final Instant TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	@Test
	void requireTrimmedTextValidatesBoundsAndNeverEchoesRawValue() {
		String maxLengthValue = "a".repeat(8);
		assertThat(DomainValidation.requireTrimmedText("token", maxLengthValue, 8)).isEqualTo(maxLengthValue);

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", null, 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("token must not be null or blank");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "", 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("token must not be null or blank");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "\u2000 \t", 8, "custom blank"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("custom blank");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "\u2000secret-token", 32))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("token must not contain leading or trailing whitespace")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("secret-token"));

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "secret-token ", 32))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("token must not contain leading or trailing whitespace")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("secret-token"));

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "secret-12345", 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("token must not exceed 8 characters")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("secret-12345"));
	}

	@Test
	void validateOptionalTrimmedTextAllowsNullAndRejectsBlankUntrimmedOrOversizedValues() {
		assertThat(DomainValidation.validateOptionalTrimmedText("reference", null, 8)).isNull();
		String maxLengthValue = "r".repeat(8);
		assertThat(DomainValidation.validateOptionalTrimmedText("reference", maxLengthValue, 8))
				.isEqualTo(maxLengthValue);

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText("reference", "", 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("reference must not be blank");

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText("reference", "   ", 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("reference must not be blank");

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText("reference", " secret-ref", 32))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("reference must not contain leading or trailing whitespace")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("secret-ref"));

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText("reference", "secret-ref-1", 8))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("reference must not exceed 8 characters")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("secret-ref-1"));
	}

	@Test
	void rejectsInvalidHelperArgumentsBeforeEvaluatingInput() {
		assertThatThrownBy(() -> DomainValidation.requireTrimmedText(null, "abc", 8))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("fieldName must not be null");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("   ", "abc", 8))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("fieldName must not be blank");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "abc", 0))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("maxLength must be positive");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "abc", 8, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("blankMessage must not be null");

		assertThatThrownBy(() -> DomainValidation.requireTrimmedText("token", "abc", 8, "  "))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("blankMessage must not be blank");

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText(null, null, 0))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("fieldName must not be null");

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText(" ", null, 8))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("fieldName must not be blank");

		assertThatThrownBy(() -> DomainValidation.validateOptionalTrimmedText("reference", null, -1))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("maxLength must be positive");
	}

	@Test
	void preservesValidationBehaviorAndMessageSubstringsAcrossDomainTypes() {
		String maxRef = "r".repeat(Payment.MAX_PROVIDER_REFERENCE_LENGTH);
		String maxReason = "e".repeat(Payment.MAX_FAILURE_REASON_LENGTH);
		String maxKey = "k".repeat(PaymentIdempotencyKey.MAX_LENGTH);

		assertThat(new PaymentChargeResult(BLIK, maxRef).providerReference()).isEqualTo(maxRef);
		assertThat(new PaymentIdempotencyKey(maxKey).value()).isEqualTo(maxKey);

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.SUCCEEDED, BLIK, " ", null, TIMESTAMP, TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not be null or blank when status is SUCCEEDED");

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.FAILED, BLIK, " ref", maxReason, TIMESTAMP, TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not contain leading or trailing whitespace");

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.FAILED, BLIK, null, "   ", TIMESTAMP, TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("failureReason must not be null or blank when status is FAILED");

		assertThatThrownBy(() -> new PermanentPaymentProviderException(null, "  "))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("failureReason must not be null or blank");

		assertThatThrownBy(() -> new PermanentPaymentProviderException(BLIK, "Declined", ""))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not be blank");

		assertThatThrownBy(() -> new PermanentPaymentProviderException(BLIK, "Declined", " ref-1"))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not contain leading or trailing whitespace")
				.satisfies(ex -> assertThat(ex.getMessage()).doesNotContain("ref-1"));

		assertThatThrownBy(() -> new PermanentPaymentProviderException(
				BLIK,
				"Declined",
				"x".repeat(Payment.MAX_PROVIDER_REFERENCE_LENGTH + 1)
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not exceed 128 characters");

		assertThatThrownBy(() -> new PaymentChargeResult(BLIK, "ref "))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("providerReference must not contain leading or trailing whitespace");

		assertThatThrownBy(() -> new PaymentIdempotencyKey("x".repeat(PaymentIdempotencyKey.MAX_LENGTH + 1)))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessage("PaymentIdempotencyKey value must not exceed 128 characters");
	}

}
