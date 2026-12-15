package com.orderplatform.payment_service.application.service;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.in.PaymentProcessingOutcome;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import com.orderplatform.payment_service.application.port.out.DuplicateOrderPaymentException;
import com.orderplatform.payment_service.application.port.out.DuplicateProcessedEventException;
import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentIdempotencyKey;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PaymentStatus;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class ProcessOrderCreatedPaymentServiceTest {

	private static final UUID EVENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final Money PLN_MONEY = Money.of(new BigDecimal("149.9900"), "PLN");
	private static final Instant OCCURRED_AT = Instant.parse("2026-05-01T10:15:30.123456Z");
	private static final Instant FIXED_NOW = Instant.parse("2026-05-01T10:15:31.654321Z");
	private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");
	private static final PaymentProvider STRIPE_CARD = PaymentProvider.of("STRIPE_CARD");

	private PaymentRepository paymentRepository;
	private ProcessedEventRepository processedEventRepository;
	private PaymentGateway paymentGateway;
	private ProcessOrderCreatedPaymentService service;

	@BeforeEach
	void setUp() {
		paymentRepository = mock(PaymentRepository.class);
		processedEventRepository = mock(ProcessedEventRepository.class);
		paymentGateway = mock(PaymentGateway.class);
		service = new ProcessOrderCreatedPaymentService(
				paymentRepository,
				processedEventRepository,
				paymentGateway,
				FIXED_CLOCK
		);
	}

	@Test
	void chargesProviderInExactOrderAndPersistsSucceededPaymentAtomicallyWithOrderIdempotencyKey() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		PaymentChargeCommand expectedChargeCommand = new PaymentChargeCommand(
				ORDER_ID,
				PLN_MONEY,
				PaymentIdempotencyKey.forOrder(ORDER_ID)
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(expectedChargeCommand))
				.thenReturn(new PaymentChargeResult(BLIK, "sim-blik-ref-001"));

		PaymentProcessingOutcome outcome = service.process(command);

		ArgumentCaptor<PaymentChargeCommand> chargeCaptor = ArgumentCaptor.forClass(PaymentChargeCommand.class);
		ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
		ArgumentCaptor<ProcessedEvent> eventCaptor = ArgumentCaptor.forClass(ProcessedEvent.class);

		InOrder order = inOrder(processedEventRepository, paymentRepository, paymentGateway);
		order.verify(processedEventRepository).existsByEventId(EVENT_ID);
		order.verify(paymentRepository).existsByOrderId(ORDER_ID);
		order.verify(paymentGateway).charge(chargeCaptor.capture());
		order.verify(paymentRepository).insertWithProcessedEvent(paymentCaptor.capture(), eventCaptor.capture());

		verify(processedEventRepository, never()).insert(any());
		verifyNoMoreInteractions(processedEventRepository, paymentRepository, paymentGateway);

		assertThat(chargeCaptor.getValue().idempotencyKey()).isEqualTo(PaymentIdempotencyKey.forOrder(ORDER_ID));

		Payment persistedPayment = paymentCaptor.getValue();
		assertThat(persistedPayment.orderId()).isEqualTo(ORDER_ID);
		assertThat(persistedPayment.money()).isEqualTo(PLN_MONEY);
		assertThat(persistedPayment.status()).isEqualTo(PaymentStatus.SUCCEEDED);
		assertThat(persistedPayment.provider()).isEqualTo(BLIK);
		assertThat(persistedPayment.providerReference()).isEqualTo("sim-blik-ref-001");
		assertThat(persistedPayment.failureReason()).isNull();
		assertThat(persistedPayment.createdAt()).isEqualTo(FIXED_NOW);
		assertThat(persistedPayment.updatedAt()).isEqualTo(FIXED_NOW);

		assertThat(eventCaptor.getValue())
				.isEqualTo(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.Settled(persistedPayment));
	}

	@Test
	void persistsFailedPaymentAndProcessedEventOnPermanentProviderDeclineWithoutOptionalReference() {
		Money eurMoney = Money.of(new BigDecimal("49.0042"), "EUR");
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				eurMoney,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(PaymentChargeCommand.forOrder(ORDER_ID, eurMoney)))
				.thenThrow(new PermanentPaymentProviderException(STRIPE_CARD, "Card declined"));

		PaymentProcessingOutcome outcome = service.process(command);

		ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
		ArgumentCaptor<ProcessedEvent> eventCaptor = ArgumentCaptor.forClass(ProcessedEvent.class);
		verify(paymentRepository, times(1)).insertWithProcessedEvent(paymentCaptor.capture(), eventCaptor.capture());
		verify(processedEventRepository, never()).insert(any());

		Payment persistedPayment = paymentCaptor.getValue();
		assertThat(persistedPayment.status()).isEqualTo(PaymentStatus.FAILED);
		assertThat(persistedPayment.provider()).isEqualTo(STRIPE_CARD);
		assertThat(persistedPayment.providerReference()).isNull();
		assertThat(persistedPayment.failureReason()).isEqualTo("Card declined");
		assertThat(persistedPayment.money()).isEqualTo(eurMoney);
		assertThat(eventCaptor.getValue()).isEqualTo(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.Settled(persistedPayment));
	}

	@Test
	void preservesOptionalProviderReferenceOnPermanentProviderDecline() {
		Money eurMoney = Money.of(new BigDecimal("49.0042"), "EUR");
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				eurMoney,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(PaymentChargeCommand.forOrder(ORDER_ID, eurMoney)))
				.thenThrow(new PermanentPaymentProviderException(
						STRIPE_CARD,
						"Insufficient funds",
						"stripe-decline-ref-99"
				));

		PaymentProcessingOutcome outcome = service.process(command);

		ArgumentCaptor<Payment> paymentCaptor = ArgumentCaptor.forClass(Payment.class);
		verify(paymentRepository).insertWithProcessedEvent(paymentCaptor.capture(), any());
		Payment persistedPayment = paymentCaptor.getValue();
		assertThat(persistedPayment.status()).isEqualTo(PaymentStatus.FAILED);
		assertThat(persistedPayment.providerReference()).isEqualTo("stripe-decline-ref-99");
		assertThat(persistedPayment.failureReason()).isEqualTo("Insufficient funds");
		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.Settled(persistedPayment));
	}

	@Test
	void propagatesTransientProviderExceptionWithoutWritingToDatabase() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		TransientPaymentProviderException transientFailure =
				new TransientPaymentProviderException(BLIK, "Provider timeout");
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenThrow(transientFailure);

		assertThatThrownBy(() -> service.process(command))
				.isSameAs(transientFailure);

		verify(paymentRepository, never()).insertWithProcessedEvent(any(), any());
		verify(paymentRepository, never()).insert(any());
		verify(processedEventRepository, never()).insert(any());
	}

	@Test
	void propagatesUnsupportedCurrencyExceptionWithoutWritingToDatabase() {
		Money gbpMoney = Money.of(new BigDecimal("25.0000"), "GBP");
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				gbpMoney,
				OCCURRED_AT
		);
		UnsupportedCurrencyException unsupportedCurrency = new UnsupportedCurrencyException("GBP");
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenThrow(unsupportedCurrency);

		assertThatThrownBy(() -> service.process(command))
				.isSameAs(unsupportedCurrency);

		verify(paymentRepository, never()).insertWithProcessedEvent(any(), any());
		verify(paymentRepository, never()).insert(any());
		verify(processedEventRepository, never()).insert(any());
	}

	@Test
	void rejectsNullCommandWithZeroDependencyInteractionsAndPropagatesDomainValidationFromGateway() {
		assertThatThrownBy(() -> service.process(null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("command must not be null");
		verifyNoInteractions(paymentRepository, processedEventRepository, paymentGateway);

		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		PaymentDomainValidationException domainValidationException =
				new PaymentDomainValidationException("Invalid charge command");
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenThrow(domainValidationException);

		assertThatThrownBy(() -> service.process(command))
				.isSameAs(domainValidationException);

		verify(paymentRepository, never()).insertWithProcessedEvent(any(), any());
		verify(paymentRepository, never()).insert(any());
		verify(processedEventRepository, never()).insert(any());
	}

	@Test
	void skipsFastPathDuplicateEventIdWithZeroProviderCallsAndZeroWrites() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(true);

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedDuplicateEvent(EVENT_ID, ORDER_ID));
		verify(processedEventRepository).existsByEventId(EVENT_ID);
		verifyNoMoreInteractions(processedEventRepository);
		verifyNoInteractions(paymentRepository, paymentGateway);
	}

	@Test
	void recordsOnlyProcessedEventAndSkipsProviderWhenFastPathDetectsAlreadySettledOrder() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(true);

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, ORDER_ID));
		verifyNoInteractions(paymentGateway);
		verify(paymentRepository, never()).insertWithProcessedEvent(any(), any());
		verify(paymentRepository, never()).insert(any());
		verify(processedEventRepository).insert(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
	}

	@Test
	void treatsConcurrentDuplicateProcessedEventDuringFastPathRecoveryInsertAsIdempotentNoOp() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(true);
		doThrow(new DuplicateProcessedEventException(EVENT_ID))
				.when(processedEventRepository).insert(any());

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, ORDER_ID));
		verifyNoInteractions(paymentGateway);
		verify(processedEventRepository).insert(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
	}

	@Test
	void handlesRaceDuplicateProcessedEventExceptionWithoutSecondaryInsert() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenReturn(new PaymentChargeResult(BLIK, "sim-blik-ref"));
		doThrow(new DuplicateProcessedEventException(EVENT_ID))
				.when(paymentRepository).insertWithProcessedEvent(any(), any());

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedDuplicateEvent(EVENT_ID, ORDER_ID));
		verify(paymentRepository, times(1)).insertWithProcessedEvent(any(), any());
		verify(processedEventRepository, never()).insert(any());
	}

	@Test
	void recoversFromRaceDuplicateOrderPaymentExceptionByInsertingOnlyProcessedEvent() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenReturn(new PaymentChargeResult(BLIK, "sim-blik-ref"));
		doThrow(new DuplicateOrderPaymentException(ORDER_ID))
				.when(paymentRepository).insertWithProcessedEvent(any(), any());

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, ORDER_ID));
		verify(paymentRepository, times(1)).insertWithProcessedEvent(any(), any());
		verify(processedEventRepository).insert(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
	}

	@Test
	void treatsSecondaryDuplicateProcessedEventDuringRaceRecoveryAsIdempotentNoOp() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenReturn(new PaymentChargeResult(BLIK, "sim-blik-ref"));
		doThrow(new DuplicateOrderPaymentException(ORDER_ID))
				.when(paymentRepository).insertWithProcessedEvent(any(), any());
		doThrow(new DuplicateProcessedEventException(EVENT_ID))
				.when(processedEventRepository).insert(any());

		PaymentProcessingOutcome outcome = service.process(command);

		assertThat(outcome).isEqualTo(new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, ORDER_ID));
		verify(paymentRepository, times(1)).insertWithProcessedEvent(any(), any());
		verify(processedEventRepository).insert(ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, FIXED_NOW));
	}

	@Test
	void propagatesUnexpectedPersistenceExceptionUntouchedWithoutSecondaryWrites() {
		ProcessOrderCreatedPaymentCommand command = new ProcessOrderCreatedPaymentCommand(
				EVENT_ID,
				ORDER_ID,
				PLN_MONEY,
				OCCURRED_AT
		);
		IllegalStateException unexpectedDbError = new IllegalStateException("Simulated unexpected DB error");
		when(processedEventRepository.existsByEventId(EVENT_ID)).thenReturn(false);
		when(paymentRepository.existsByOrderId(ORDER_ID)).thenReturn(false);
		when(paymentGateway.charge(any())).thenReturn(new PaymentChargeResult(BLIK, "sim-blik-ref"));
		doThrow(unexpectedDbError).when(paymentRepository).insertWithProcessedEvent(any(), any());

		assertThatThrownBy(() -> service.process(command))
				.isSameAs(unexpectedDbError);

		verify(processedEventRepository, never()).insert(any());
	}

	@Test
	void enforcesCommandOutcomeAndConstructorInvariants() {
		Instant nanosTimestamp = Instant.parse("2026-05-01T10:15:30.123456789Z");
		ProcessOrderCreatedPaymentCommand fromFactory = ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("19.99"),
				"EUR",
				nanosTimestamp
		);
		assertThat(fromFactory.money()).isEqualTo(Money.of(new BigDecimal("19.9900"), "EUR"));
		assertThat(fromFactory.occurredAt()).isEqualTo(Instant.parse("2026-05-01T10:15:30.123456Z"));

		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentCommand(null, ORDER_ID, PLN_MONEY, OCCURRED_AT))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("eventId");
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentCommand(EVENT_ID, null, PLN_MONEY, OCCURRED_AT))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("orderId");
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentCommand(EVENT_ID, ORDER_ID, null, OCCURRED_AT))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("money");
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentCommand(EVENT_ID, ORDER_ID, PLN_MONEY, null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("occurredAt");
		assertThatThrownBy(() -> ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("0.0000"),
				"PLN",
				OCCURRED_AT
		)).isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("10.0000"),
				"ZZZ",
				OCCURRED_AT
		)).isInstanceOf(PaymentDomainValidationException.class);

		assertThatThrownBy(() -> new PaymentProcessingOutcome.Settled(null))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentProcessingOutcome.SkippedDuplicateEvent(null, ORDER_ID))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentProcessingOutcome.SkippedDuplicateEvent(EVENT_ID, null))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentProcessingOutcome.SkippedAlreadySettledOrder(null, ORDER_ID))
				.isInstanceOf(PaymentDomainValidationException.class);
		assertThatThrownBy(() -> new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, null))
				.isInstanceOf(PaymentDomainValidationException.class);

		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentService(
				null, processedEventRepository, paymentGateway, FIXED_CLOCK
		)).isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentService(
				paymentRepository, null, paymentGateway, FIXED_CLOCK
		)).isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentService(
				paymentRepository, processedEventRepository, null, FIXED_CLOCK
		)).isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> new ProcessOrderCreatedPaymentService(
				paymentRepository, processedEventRepository, paymentGateway, null
		)).isInstanceOf(NullPointerException.class);
	}

}
