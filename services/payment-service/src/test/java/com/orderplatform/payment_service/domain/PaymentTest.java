package com.orderplatform.payment_service.domain;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final Money MONEY = Money.of(new BigDecimal("149.9900"), "PLN");
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");
	private static final Instant RAW_TIMESTAMP = Instant.parse("2026-04-12T10:15:30.123456789Z");
	private static final Instant EXPECTED_TRUNCATED_TIMESTAMP = Instant.parse("2026-04-12T10:15:30.123456Z");

	@Test
	void createsSucceededPaymentAndTruncatesTimestampsToMicroseconds() {
		PaymentChargeResult chargeResult = new PaymentChargeResult(BLIK, "sim-blik-ref-001");

		Payment payment = Payment.succeeded(PAYMENT_ID, ORDER_ID, MONEY, chargeResult, RAW_TIMESTAMP);

		assertThat(payment.id()).isEqualTo(PAYMENT_ID);
		assertThat(payment.orderId()).isEqualTo(ORDER_ID);
		assertThat(payment.money()).isEqualTo(MONEY);
		assertThat(payment.amount()).isEqualTo(new BigDecimal("149.9900"));
		assertThat(payment.currency()).isEqualTo("PLN");
		assertThat(payment.status()).isEqualTo(PaymentStatus.SUCCEEDED);
		assertThat(payment.provider()).isEqualTo(BLIK);
		assertThat(payment.providerReference()).isEqualTo("sim-blik-ref-001");
		assertThat(payment.failureReason()).isNull();
		assertThat(payment.createdAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);
		assertThat(payment.updatedAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);
	}

	@Test
	void createsSucceededPaymentUsingClock() {
		Clock clock = Clock.fixed(RAW_TIMESTAMP, ZoneOffset.UTC);
		PaymentChargeResult chargeResult = new PaymentChargeResult(BLIK, "sim-blik-ref-002");

		Payment payment = Payment.succeeded(ORDER_ID, MONEY, chargeResult, clock);

		assertThat(payment.id()).isNotNull();
		assertThat(payment.status()).isEqualTo(PaymentStatus.SUCCEEDED);
		assertThat(payment.createdAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);
		assertThat(payment.updatedAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);
	}

	@Test
	void createsFailedPaymentFromPermanentPaymentProviderException() {
		PermanentPaymentProviderException declineWithoutRef =
				new PermanentPaymentProviderException(BLIK, "Insufficient funds");
		Payment failedWithoutRef = Payment.failed(PAYMENT_ID, ORDER_ID, MONEY, declineWithoutRef, RAW_TIMESTAMP);

		assertThat(failedWithoutRef.status()).isEqualTo(PaymentStatus.FAILED);
		assertThat(failedWithoutRef.provider()).isEqualTo(BLIK);
		assertThat(failedWithoutRef.providerReference()).isNull();
		assertThat(failedWithoutRef.failureReason()).isEqualTo("Insufficient funds");
		assertThat(failedWithoutRef.createdAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);
		assertThat(failedWithoutRef.updatedAt()).isEqualTo(EXPECTED_TRUNCATED_TIMESTAMP);

		Clock clock = Clock.fixed(RAW_TIMESTAMP, ZoneOffset.UTC);
		PermanentPaymentProviderException declineWithRef =
				new PermanentPaymentProviderException(BLIK, "Card declined", "decline-ref-99");
		Payment failedWithRef = Payment.failed(ORDER_ID, MONEY, declineWithRef, clock);

		assertThat(failedWithRef.status()).isEqualTo(PaymentStatus.FAILED);
		assertThat(failedWithRef.providerReference()).isEqualTo("decline-ref-99");
		assertThat(failedWithRef.failureReason()).isEqualTo("Card declined");
	}

	@Test
	void enforcesSucceededFailedAndTimestampInvariants() {
		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.SUCCEEDED, BLIK, null, null, RAW_TIMESTAMP, RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("providerReference");

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.SUCCEEDED, BLIK,
				"ref-1", "unexpected reason", RAW_TIMESTAMP, RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("failureReason must be null");

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.FAILED, BLIK, null, null, RAW_TIMESTAMP, RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("failureReason must not be null or blank");

		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.FAILED, BLIK, "   ", "Declined", RAW_TIMESTAMP, RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("providerReference");

		String oversizedReason = "x".repeat(Payment.MAX_FAILURE_REASON_LENGTH + 1);
		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.FAILED, BLIK,
				null, oversizedReason, RAW_TIMESTAMP, RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("512");

		Instant earlierUpdatedAt = RAW_TIMESTAMP.minusSeconds(1);
		assertThatThrownBy(() -> new Payment(
				PAYMENT_ID, ORDER_ID, MONEY, PaymentStatus.SUCCEEDED, BLIK,
				"ref-1", null, RAW_TIMESTAMP, earlierUpdatedAt
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("updatedAt must not be before createdAt");
	}

	@Test
	void validatesSupportingValueObjectsAndExceptionRetryClassification() {
		PaymentIdempotencyKey key = PaymentIdempotencyKey.forOrder(ORDER_ID);
		assertThat(key.value()).isEqualTo(ORDER_ID.toString());

		PaymentChargeCommand command = PaymentChargeCommand.forOrder(ORDER_ID, MONEY);
		assertThat(command.orderId()).isEqualTo(ORDER_ID);
		assertThat(command.money()).isEqualTo(MONEY);
		assertThat(command.idempotencyKey()).isEqualTo(key);

		assertThatThrownBy(() -> PaymentProvider.of("blik"))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentIdempotencyKey(" leading-space"))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentChargeResult(BLIK, "x".repeat(Payment.MAX_PROVIDER_REFERENCE_LENGTH + 1)))
				.isInstanceOf(PaymentDomainValidationException.class);

		TransientPaymentProviderException transientEx =
				new TransientPaymentProviderException(BLIK, "Provider timeout");
		assertThat(transientEx.isRetryable()).isTrue();
		assertThat(transientEx.category()).isEqualTo(PaymentFailureCategory.TRANSIENT);
		assertThat(transientEx.provider()).isEqualTo(BLIK);

		PermanentPaymentProviderException permanentEx =
				new PermanentPaymentProviderException(BLIK, "Card expired");
		assertThat(permanentEx.isRetryable()).isFalse();
		assertThat(permanentEx.category()).isEqualTo(PaymentFailureCategory.PERMANENT);
		assertThat(permanentEx.provider()).isEqualTo(BLIK);
		assertThat(permanentEx.failureReason()).isEqualTo("Card expired");

		UnsupportedCurrencyException unsupportedCurrencyEx = new UnsupportedCurrencyException("GBP");
		assertThat(unsupportedCurrencyEx.isRetryable()).isFalse();
		assertThat(unsupportedCurrencyEx.currency()).isEqualTo("GBP");

		PaymentDomainValidationException validationEx = new PaymentDomainValidationException("Invalid payload");
		assertThat(validationEx.isRetryable()).isFalse();
	}

}
