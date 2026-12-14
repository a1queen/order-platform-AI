package com.orderplatform.payment_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import com.orderplatform.payment_service.application.event.PaymentEvent;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.infrastructure.outbox.PaymentEventJsonSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class JpaPaymentRepositoryAdapterTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID EVENT_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final String AMOUNT = "987.6543";
	private static final String CURRENCY = "EUR";
	private static final String JSON_PAYLOAD = "{\"amount\":\"987.6543\",\"currency\":\"EUR\"}";
	private static final Instant FIXED_TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	private SpringDataPaymentRepository paymentRepository;
	private SpringDataProcessedEventRepository processedEventRepository;
	private SpringDataOutboxEventRepository outboxEventRepository;
	private PaymentEventJsonSerializer serializer;
	private JpaPaymentRepositoryAdapter adapter;

	@BeforeEach
	void setUp() {
		paymentRepository = mock(SpringDataPaymentRepository.class);
		processedEventRepository = mock(SpringDataProcessedEventRepository.class);
		outboxEventRepository = mock(SpringDataOutboxEventRepository.class);
		serializer = mock(PaymentEventJsonSerializer.class);
		adapter = new JpaPaymentRepositoryAdapter(
				paymentRepository,
				processedEventRepository,
				outboxEventRepository,
				serializer,
				Clock.fixed(FIXED_TIMESTAMP, ZoneOffset.UTC)
		);
	}

	@Test
	void sanitizesSerializerFailureWithoutExposingPaymentValuesOrJsonCause() {
		Payment payment = succeededPayment();
		ProcessedEvent processedEvent = processedEvent();
		IllegalArgumentException unsafeFailure = new IllegalArgumentException(JSON_PAYLOAD);
		when(serializer.serialize(any(PaymentEvent.class))).thenThrow(unsafeFailure);

		assertSanitizedOutboxFailure(payment, processedEvent);

		verify(processedEventRepository).saveAndFlush(any());
		verify(paymentRepository).saveAndFlush(any());
		verifyNoInteractions(outboxEventRepository);
	}

	@Test
	void sanitizesOutboxFlushFailureWithoutExposingPaymentValuesOrJsonCause() {
		Payment payment = succeededPayment();
		ProcessedEvent processedEvent = processedEvent();
		when(serializer.serialize(any(PaymentEvent.class))).thenReturn(JSON_PAYLOAD);
		doThrow(new DataIntegrityViolationException("DETAIL: Failing row contains " + JSON_PAYLOAD))
				.when(outboxEventRepository).saveAndFlush(any());

		assertSanitizedOutboxFailure(payment, processedEvent);

		var order = inOrder(processedEventRepository, paymentRepository, serializer, outboxEventRepository);
		order.verify(processedEventRepository).saveAndFlush(any());
		order.verify(paymentRepository).saveAndFlush(any());
		order.verify(serializer).serialize(any(PaymentEvent.class));
		order.verify(outboxEventRepository).saveAndFlush(any());
	}

	private void assertSanitizedOutboxFailure(Payment payment, ProcessedEvent processedEvent) {
		assertThatThrownBy(() -> adapter.insertWithProcessedEvent(payment, processedEvent))
				.isInstanceOf(IllegalStateException.class)
				.satisfies(failure -> {
					assertThat(failure.getMessage())
							.contains(ORDER_ID.toString(), PAYMENT_ID.toString())
							.doesNotContain(AMOUNT, CURRENCY, JSON_PAYLOAD);
					assertThat(failure.getCause()).isNull();
				});
	}

	private static Payment succeededPayment() {
		return Payment.succeeded(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal(AMOUNT), CURRENCY),
				new PaymentChargeResult(PaymentProvider.of("STRIPE_CARD"), "sim-safe-reference"),
				FIXED_TIMESTAMP
		);
	}

	private static ProcessedEvent processedEvent() {
		return ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_TIMESTAMP);
	}

}