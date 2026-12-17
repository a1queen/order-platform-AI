package com.orderplatform.payment_service.application.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PaymentStatus;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentEventsTest {

	private static final UUID EVENT_ID = UUID.fromString("11111111-1111-4111-8111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-4222-8222-222222222222");
	private static final UUID OTHER_ORDER_ID = UUID.fromString("33333333-3333-4333-8333-333333333333");
	private static final UUID PAYMENT_ID = UUID.fromString("44444444-4444-4444-8444-444444444444");
	private static final Instant RAW_TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456789Z");
	private static final Instant MICROS_TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");
	private static final Money MONEY = Money.of(new BigDecimal("49.9900"), "PLN");
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");

	@Test
	void exposesMetadataPolymorphicallyAndTruncatesOccurredAtToMicroseconds() {
		PaymentEvent succeeded = new PaymentSucceededEvent(
				EVENT_ID,
				ORDER_ID,
				RAW_TIMESTAMP,
				succeededPayment(RAW_TIMESTAMP)
		);
		assertThat(succeeded.eventType()).isEqualTo(PaymentSucceededEvent.EVENT_TYPE);
		assertThat(succeeded.eventType()).isEqualTo("payment.succeeded");
		assertThat(succeeded.schemaVersion()).isEqualTo(PaymentSucceededEvent.SCHEMA_VERSION);
		assertThat(succeeded.schemaVersion()).isEqualTo(1);
		assertThat(succeeded.occurredAt()).isEqualTo(MICROS_TIMESTAMP);

		PaymentEvent failed = new PaymentFailedEvent(
				EVENT_ID,
				ORDER_ID,
				RAW_TIMESTAMP,
				failedPayment(RAW_TIMESTAMP)
		);
		assertThat(failed.eventType()).isEqualTo(PaymentFailedEvent.EVENT_TYPE);
		assertThat(failed.eventType()).isEqualTo("payment.failed");
		assertThat(failed.schemaVersion()).isEqualTo(PaymentFailedEvent.SCHEMA_VERSION);
		assertThat(failed.schemaVersion()).isEqualTo(1);
		assertThat(failed.occurredAt()).isEqualTo(MICROS_TIMESTAMP);
	}

	@Test
	void validatesRequiredArgumentsAndPrecedenceInHelper() {
		Payment succeeded = succeededPayment(RAW_TIMESTAMP);
		Payment failed = failedPayment(RAW_TIMESTAMP);

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				null, ORDER_ID, RAW_TIMESTAMP, succeeded, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("eventId must not be null");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, null, RAW_TIMESTAMP, succeeded, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("orderId must not be null");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, ORDER_ID, RAW_TIMESTAMP, null, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("payment must not be null");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, ORDER_ID, RAW_TIMESTAMP, succeeded, null
		))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("expectedStatus must not be null");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, OTHER_ORDER_ID, null, succeeded, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("orderId must match payment.orderId");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, ORDER_ID, null, failed, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("payment status must be SUCCEEDED");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, ORDER_ID, null, succeeded, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("occurredAt must not be null");

		assertThatThrownBy(() -> PaymentEvents.validateAndNormalizeOccurredAt(
				EVENT_ID, ORDER_ID, RAW_TIMESTAMP.plusSeconds(1), succeeded, PaymentStatus.SUCCEEDED
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("occurredAt must match payment.createdAt");
	}

	@Test
	void enforcesEventRecordInvariantsViaHelper() {
		Payment succeeded = succeededPayment(RAW_TIMESTAMP);
		Payment failed = failedPayment(RAW_TIMESTAMP);

		assertThatThrownBy(() -> new PaymentSucceededEvent(EVENT_ID, ORDER_ID, RAW_TIMESTAMP, failed))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("payment status must be SUCCEEDED");

		assertThatThrownBy(() -> new PaymentFailedEvent(EVENT_ID, ORDER_ID, RAW_TIMESTAMP, succeeded))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("payment status must be FAILED");

		assertThatThrownBy(() -> new PaymentSucceededEvent(EVENT_ID, OTHER_ORDER_ID, RAW_TIMESTAMP, succeeded))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("orderId must match payment.orderId");

		assertThatThrownBy(() -> new PaymentFailedEvent(EVENT_ID, ORDER_ID, RAW_TIMESTAMP.minusSeconds(1), failed))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("occurredAt must match payment.createdAt");
	}

	private static Payment succeededPayment(Instant createdAt) {
		return Payment.succeeded(
				PAYMENT_ID,
				ORDER_ID,
				MONEY,
				new PaymentChargeResult(BLIK, "sim-blik-ref"),
				createdAt
		);
	}

	private static Payment failedPayment(Instant createdAt) {
		return Payment.failed(
				PAYMENT_ID,
				ORDER_ID,
				MONEY,
				new PermanentPaymentProviderException(BLIK, "Card declined"),
				createdAt
		);
	}

}
