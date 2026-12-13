package com.orderplatform.payment_service.application.port.in;

import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;

/**
 * Pure-Java outcome of processing an {@code order.created} payment command, allowing outer adapters
 * to observe settlement or deduplication results without introducing logging dependencies into {@code application}.
 */
public sealed interface PaymentProcessingOutcome
		permits PaymentProcessingOutcome.Settled,
				PaymentProcessingOutcome.SkippedDuplicateEvent,
				PaymentProcessingOutcome.SkippedAlreadySettledOrder {

	/**
	 * The payment charge attempt produced a terminal {@code SUCCEEDED} or {@code FAILED} {@link Payment}
	 * persisted atomically alongside its {@code ProcessedEvent} marker.
	 */
	record Settled(Payment payment) implements PaymentProcessingOutcome {

		public Settled {
			if (payment == null) {
				throw new PaymentDomainValidationException("payment must not be null");
			}
		}

	}

	/**
	 * The inbound {@code eventId} was already recorded in {@code processed_events}; no provider call was made
	 * (or a concurrent redelivery recorded it first).
	 */
	record SkippedDuplicateEvent(UUID eventId, UUID orderId) implements PaymentProcessingOutcome {

		public SkippedDuplicateEvent {
			if (eventId == null) {
				throw new PaymentDomainValidationException("eventId must not be null");
			}
			if (orderId == null) {
				throw new PaymentDomainValidationException("orderId must not be null");
			}
		}

	}

	/**
	 * A distinct {@code eventId} arrived for an {@code orderId} that already had a settled payment;
	 * only the new {@code ProcessedEvent} marker was recorded so the event can be acknowledged without looping.
	 */
	record SkippedAlreadySettledOrder(UUID eventId, UUID orderId) implements PaymentProcessingOutcome {

		public SkippedAlreadySettledOrder {
			if (eventId == null) {
				throw new PaymentDomainValidationException("eventId must not be null");
			}
			if (orderId == null) {
				throw new PaymentDomainValidationException("orderId must not be null");
			}
		}

	}

}
