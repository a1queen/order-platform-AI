package com.orderplatform.payment_service.application.service;

import java.time.Clock;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.in.PaymentProcessingOutcome;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentUseCase;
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
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;

/**
 * Pure-Java application use case implementing the idempotent {@code order.created} payment processing flow.
 * <p>
 * Executes fast-path deduplication reads before invoking {@link PaymentGateway#charge(PaymentChargeCommand)} strictly
 * outside any open database transaction, persists terminal {@code SUCCEEDED} and {@code FAILED} outcomes atomically
 * with {@link ProcessedEvent}, and recovers from duplicate-order races by recording only {@link ProcessedEvent} in
 * a separate short transaction so duplicate events cannot loop indefinitely.
 */
public final class ProcessOrderCreatedPaymentService implements ProcessOrderCreatedPaymentUseCase {

	private final PaymentRepository paymentRepository;
	private final ProcessedEventRepository processedEventRepository;
	private final PaymentGateway paymentGateway;
	private final Clock clock;

	public ProcessOrderCreatedPaymentService(
			PaymentRepository paymentRepository,
			ProcessedEventRepository processedEventRepository,
			PaymentGateway paymentGateway,
			Clock clock
	) {
		this.paymentRepository = Objects.requireNonNull(paymentRepository, "paymentRepository must not be null");
		this.processedEventRepository = Objects.requireNonNull(
				processedEventRepository,
				"processedEventRepository must not be null"
		);
		this.paymentGateway = Objects.requireNonNull(paymentGateway, "paymentGateway must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	@Override
	public PaymentProcessingOutcome process(ProcessOrderCreatedPaymentCommand command) {
		if (command == null) {
			throw new PaymentDomainValidationException("command must not be null");
		}

		UUID eventId = command.eventId();
		UUID orderId = command.orderId();
		Money money = command.money();

		if (processedEventRepository.existsByEventId(eventId)) {
			return new PaymentProcessingOutcome.SkippedDuplicateEvent(eventId, orderId);
		}
		if (paymentRepository.existsByOrderId(orderId)) {
			recordProcessedEventIdempotently(eventId, orderId);
			return new PaymentProcessingOutcome.SkippedAlreadySettledOrder(eventId, orderId);
		}

		PaymentChargeCommand chargeCommand = PaymentChargeCommand.forOrder(orderId, money);
		Payment payment;
		try {
			PaymentChargeResult chargeResult = paymentGateway.charge(chargeCommand);
			payment = Payment.succeeded(orderId, money, chargeResult, clock);
		}
		catch (PermanentPaymentProviderException permanentDecline) {
			payment = Payment.failed(orderId, money, permanentDecline, clock);
		}

		ProcessedEvent processedEvent = ProcessedEvent.orderCreated(eventId, orderId, clock.instant());
		try {
			paymentRepository.insertWithProcessedEvent(payment, processedEvent);
			return new PaymentProcessingOutcome.Settled(payment);
		}
		catch (DuplicateProcessedEventException ex) {
			return new PaymentProcessingOutcome.SkippedDuplicateEvent(eventId, orderId);
		}
		catch (DuplicateOrderPaymentException ex) {
			recordProcessedEventIdempotently(eventId, orderId);
			return new PaymentProcessingOutcome.SkippedAlreadySettledOrder(eventId, orderId);
		}
	}

	private void recordProcessedEventIdempotently(UUID eventId, UUID orderId) {
		ProcessedEvent processedEvent = ProcessedEvent.orderCreated(eventId, orderId, clock.instant());
		try {
			processedEventRepository.insert(processedEvent);
		}
		catch (DuplicateProcessedEventException ignored) {
			// Concurrent consumer already recorded this eventId; treat as idempotent no-op.
		}
	}

}
