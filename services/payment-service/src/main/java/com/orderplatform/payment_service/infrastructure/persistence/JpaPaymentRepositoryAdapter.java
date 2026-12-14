package com.orderplatform.payment_service.infrastructure.persistence;

import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.payment_service.application.event.PaymentEvent;
import com.orderplatform.payment_service.application.event.PaymentFailedEvent;
import com.orderplatform.payment_service.application.event.PaymentSucceededEvent;
import com.orderplatform.payment_service.application.port.out.DuplicateOrderPaymentException;
import com.orderplatform.payment_service.application.port.out.DuplicateProcessedEventException;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.infrastructure.outbox.PaymentEventJsonSerializer;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JpaPaymentRepositoryAdapter implements PaymentRepository {

	private final SpringDataPaymentRepository paymentRepository;
	private final SpringDataProcessedEventRepository processedEventRepository;
	private final SpringDataOutboxEventRepository outboxEventRepository;
	private final PaymentEventJsonSerializer paymentEventJsonSerializer;
	private final Clock clock;

	JpaPaymentRepositoryAdapter(
			SpringDataPaymentRepository paymentRepository,
			SpringDataProcessedEventRepository processedEventRepository,
			SpringDataOutboxEventRepository outboxEventRepository,
			PaymentEventJsonSerializer paymentEventJsonSerializer,
			Clock clock
	) {
		this.paymentRepository = Objects.requireNonNull(paymentRepository, "paymentRepository must not be null");
		this.processedEventRepository = Objects.requireNonNull(
				processedEventRepository,
				"processedEventRepository must not be null"
		);
		this.outboxEventRepository = Objects.requireNonNull(
				outboxEventRepository,
				"outboxEventRepository must not be null"
		);
		this.paymentEventJsonSerializer = Objects.requireNonNull(
				paymentEventJsonSerializer,
				"paymentEventJsonSerializer must not be null"
		);
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	@Override
	@Transactional(readOnly = true)
	public Optional<Payment> findByOrderId(UUID orderId) {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		return paymentRepository.findByOrderId(orderId).map(PaymentPersistenceMapper::toDomain);
	}

	@Override
	@Transactional(readOnly = true)
	public boolean existsByOrderId(UUID orderId) {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		return paymentRepository.existsByOrderId(orderId);
	}

	@Override
	@Transactional
	public void insert(Payment payment) {
		if (payment == null) {
			throw new PaymentDomainValidationException("payment must not be null");
		}
		try {
			paymentRepository.saveAndFlush(PaymentPersistenceMapper.toEntity(payment));
		}
		catch (DataIntegrityViolationException ex) {
			RuntimeException translated = PersistenceConstraintExceptionTranslator.translateOrderPaymentConflict(
					ex,
					payment.orderId()
			);
			if (translated instanceof DuplicateOrderPaymentException) {
				throw new DuplicateOrderPaymentException(payment.orderId());
			}
			throw sanitizedPersistenceFailure(payment, null);
		}
	}

	@Override
	@Transactional
	public void insertWithProcessedEvent(Payment payment, ProcessedEvent processedEvent) {
		if (payment == null) {
			throw new PaymentDomainValidationException("payment must not be null");
		}
		if (processedEvent == null) {
			throw new PaymentDomainValidationException("processedEvent must not be null");
		}
		if (!payment.orderId().equals(processedEvent.orderId())) {
			throw new PaymentDomainValidationException(
					"payment.orderId and processedEvent.orderId must match"
			);
		}
		try {
			// Insert and flush processed_events FIRST so exact redeliveries (same eventId + same orderId)
			// deterministically raise DuplicateProcessedEventException before touching payments.
			processedEventRepository.saveAndFlush(PaymentPersistenceMapper.toEntity(processedEvent));
		}
		catch (DataIntegrityViolationException ex) {
			throw sanitizedSettlementFailure(ex, payment, processedEvent);
		}
		try {
			paymentRepository.saveAndFlush(PaymentPersistenceMapper.toEntity(payment));
		}
		catch (DataIntegrityViolationException ex) {
			throw sanitizedSettlementFailure(ex, payment, processedEvent);
		}

		UUID outboxEventId = UUID.randomUUID();
		PaymentEvent paymentEvent = toPaymentEvent(payment, outboxEventId);
		try {
			String payload = paymentEventJsonSerializer.serialize(paymentEvent);
			String eventType = (paymentEvent instanceof PaymentSucceededEvent)
					? PaymentSucceededEvent.EVENT_TYPE
					: PaymentFailedEvent.EVENT_TYPE;
			int schemaVersion = (paymentEvent instanceof PaymentSucceededEvent)
					? PaymentSucceededEvent.SCHEMA_VERSION
					: PaymentFailedEvent.SCHEMA_VERSION;
			OutboxEventJpaEntity outboxEvent = OutboxEventJpaEntity.pending(
					outboxEventId,
					"Payment",
					payment.orderId(),
					eventType,
					schemaVersion,
					payload,
					clock.instant().truncatedTo(ChronoUnit.MICROS)
			);
			outboxEventRepository.saveAndFlush(outboxEvent);
		}
		catch (RuntimeException ignored) {
			throw new IllegalStateException(
					"Unable to persist payment outbox event (orderId=" + payment.orderId()
							+ ", paymentId=" + payment.id()
							+ ", outboxEventId=" + outboxEventId + ")"
			);
		}
	}

	private static PaymentEvent toPaymentEvent(Payment payment, UUID eventId) {
		return switch (payment.status()) {
			case SUCCEEDED -> new PaymentSucceededEvent(
					eventId,
					payment.orderId(),
					payment.createdAt().truncatedTo(ChronoUnit.MICROS),
					payment
			);
			case FAILED -> new PaymentFailedEvent(
					eventId,
					payment.orderId(),
					payment.createdAt().truncatedTo(ChronoUnit.MICROS),
					payment
			);
			default -> throw new IllegalStateException(
					"Unsupported payment status (paymentId=" + payment.id() + ", status=" + payment.status() + ")"
			);
		};
	}

	private static RuntimeException sanitizedSettlementFailure(
			DataIntegrityViolationException ex,
			Payment payment,
			ProcessedEvent processedEvent
	) {
		RuntimeException translated = PersistenceConstraintExceptionTranslator.translate(
				ex,
				payment.orderId(),
				processedEvent.eventId()
		);
		if (translated instanceof DuplicateOrderPaymentException) {
			return new DuplicateOrderPaymentException(payment.orderId());
		}
		if (translated instanceof DuplicateProcessedEventException) {
			return new DuplicateProcessedEventException(processedEvent.eventId());
		}
		return sanitizedPersistenceFailure(payment, processedEvent);
	}

	private static DataIntegrityViolationException sanitizedPersistenceFailure(
			Payment payment,
			ProcessedEvent processedEvent
	) {
		String message = "Unable to persist payment (orderId=" + payment.orderId() + ", paymentId=" + payment.id();
		if (processedEvent != null) {
			message += ", eventId=" + processedEvent.eventId();
		}
		return new DataIntegrityViolationException(message + ")");
	}

}
