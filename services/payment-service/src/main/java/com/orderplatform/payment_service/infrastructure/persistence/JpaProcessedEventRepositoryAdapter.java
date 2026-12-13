package com.orderplatform.payment_service.infrastructure.persistence;

import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JpaProcessedEventRepositoryAdapter implements ProcessedEventRepository {

	private final SpringDataProcessedEventRepository processedEventRepository;

	JpaProcessedEventRepositoryAdapter(SpringDataProcessedEventRepository processedEventRepository) {
		this.processedEventRepository = Objects.requireNonNull(
				processedEventRepository,
				"processedEventRepository must not be null"
		);
	}

	@Override
	@Transactional(readOnly = true)
	public boolean existsByEventId(UUID eventId) {
		if (eventId == null) {
			throw new PaymentDomainValidationException("eventId must not be null");
		}
		return processedEventRepository.existsById(eventId);
	}

	@Override
	@Transactional
	public void insert(ProcessedEvent processedEvent) {
		if (processedEvent == null) {
			throw new PaymentDomainValidationException("processedEvent must not be null");
		}
		try {
			processedEventRepository.saveAndFlush(PaymentPersistenceMapper.toEntity(processedEvent));
		}
		catch (DataIntegrityViolationException ex) {
			throw PersistenceConstraintExceptionTranslator.translateProcessedEventConflict(
					ex,
					processedEvent.eventId()
			);
		}
	}

}
