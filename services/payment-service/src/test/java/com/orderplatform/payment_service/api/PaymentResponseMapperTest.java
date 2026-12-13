package com.orderplatform.payment_service.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.api.dto.PaymentResponse;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentResponseMapperTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final Instant TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	@Test
	void mapsSucceededPaymentWithScaleFourAmountStringAndProviderReference() {
		Payment payment = Payment.succeeded(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal("125.5"), "PLN"),
				new PaymentChargeResult(PaymentProvider.of("BLIK"), "sim-blik-ref-1"),
				TIMESTAMP
		);

		PaymentResponse response = PaymentResponseMapper.toResponse(payment);

		assertThat(response).isEqualTo(new PaymentResponse(
				PAYMENT_ID,
				ORDER_ID,
				"125.5000",
				"PLN",
				"SUCCEEDED",
				"BLIK",
				"sim-blik-ref-1",
				null,
				TIMESTAMP,
				TIMESTAMP
		));
	}

	@Test
	void mapsFailedPaymentWithFailureReasonAndNullProviderReference() {
		Payment payment = Payment.failed(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal("42.0042"), "EUR"),
				new PermanentPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "Card declined by issuer"),
				TIMESTAMP
		);

		PaymentResponse response = PaymentResponseMapper.toResponse(payment);

		assertThat(response).isEqualTo(new PaymentResponse(
				PAYMENT_ID,
				ORDER_ID,
				"42.0042",
				"EUR",
				"FAILED",
				"STRIPE_CARD",
				null,
				"Card declined by issuer",
				TIMESTAMP,
				TIMESTAMP
		));
	}

}
