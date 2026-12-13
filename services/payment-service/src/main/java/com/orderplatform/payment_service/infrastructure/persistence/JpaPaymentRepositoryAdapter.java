package com.orderplatform.payment_service.infrastructure.persistence;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JpaPaymentRepositoryAdapter implements PaymentRepository {

	private final SpringDataPaymentRepository paymentRepository;
	private final SpringDataProcessedEventRepository processedEventRepository;

	JpaPaymentRepositoryAdapter(
			SpringDataPaymentRepository paymentRepository,
			SpringDataProcessedEventRepository processedEventRepository
	) {
		this.paymentRepository = Objects.requireNonNull(paymentRepository, "paymentRepository must not be null");
		this.processedEventRepository = Objects.requireNonNull(
				processedEventRepository,
				"processedEventRepository must not be null"
		);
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
			throw PersistenceConstraintExceptionTranslator.translateOrderPaymentConflict(ex, payment.orderId());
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
			paymentRepository.saveAndFlush(PaymentPersistenceMapper.toEntity(payment));
		}
		catch (DataIntegrityViolationException ex) {
			throw PersistenceConstraintExceptionTranslator.translate(
					ex,
					payment.orderId(),
					processedEvent.eventId()
			);
		}
	}

}
