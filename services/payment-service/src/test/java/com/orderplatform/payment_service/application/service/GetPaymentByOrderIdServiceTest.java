package com.orderplatform.payment_service.application.service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentProvider;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class GetPaymentByOrderIdServiceTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final Instant TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	@Mock
	private PaymentRepository paymentRepository;

	private GetPaymentByOrderIdService service;

	@BeforeEach
	void setUp() {
		service = new GetPaymentByOrderIdService(paymentRepository);
	}

	@Test
	void returnsPersistedPaymentWhenFound() {
		Payment expected = Payment.succeeded(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal("199.5000"), "PLN"),
				new PaymentChargeResult(PaymentProvider.of("BLIK"), "sim-blik-123"),
				TIMESTAMP
		);
		when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.of(expected));

		Payment actual = service.getByOrderId(ORDER_ID);

		assertThat(actual).isEqualTo(expected);
		verify(paymentRepository).findByOrderId(ORDER_ID);
	}

	@Test
	void throwsPaymentNotFoundExceptionWhenOrderHasNoPayment() {
		when(paymentRepository.findByOrderId(ORDER_ID)).thenReturn(Optional.empty());

		assertThatThrownBy(() -> service.getByOrderId(ORDER_ID))
				.isInstanceOf(PaymentNotFoundException.class)
				.satisfies(ex -> assertThat(((PaymentNotFoundException) ex).getOrderId()).isEqualTo(ORDER_ID));
	}

	@Test
	void rejectsNullOrderIdWithoutCallingRepository() {
		assertThatThrownBy(() -> service.getByOrderId(null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("orderId");

		verifyNoInteractions(paymentRepository);
	}

}
