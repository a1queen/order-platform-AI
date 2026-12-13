package com.orderplatform.payment_service.infrastructure.persistence;

import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentProvider;

final class PaymentPersistenceMapper {

	private PaymentPersistenceMapper() {
	}

	static PaymentJpaEntity toEntity(Payment payment) {
		return new PaymentJpaEntity(
				payment.id(),
				payment.orderId(),
				payment.amount(),
				payment.currency(),
				payment.provider().code(),
				payment.providerReference(),
				payment.status(),
				payment.failureReason(),
				payment.createdAt(),
				payment.updatedAt()
		);
	}

	static Payment toDomain(PaymentJpaEntity entity) {
		return Payment.restore(
				entity.getId(),
				entity.getOrderId(),
				Money.of(entity.getAmount(), entity.getCurrency()),
				entity.getStatus(),
				PaymentProvider.of(entity.getProvider()),
				entity.getProviderReference(),
				entity.getFailureReason(),
				entity.getCreatedAt(),
				entity.getUpdatedAt()
		);
	}

	static ProcessedEventJpaEntity toEntity(ProcessedEvent processedEvent) {
		return new ProcessedEventJpaEntity(
				processedEvent.eventId(),
				processedEvent.orderId(),
				processedEvent.eventType(),
				processedEvent.processedAt()
		);
	}

	static ProcessedEvent toDomain(ProcessedEventJpaEntity entity) {
		return ProcessedEvent.of(
				entity.getEventId(),
				entity.getOrderId(),
				entity.getEventType(),
				entity.getProcessedAt()
		);
	}

}
