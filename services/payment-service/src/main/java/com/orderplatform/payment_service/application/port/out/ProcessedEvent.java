package com.orderplatform.payment_service.application.port.out;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import com.orderplatform.payment_service.domain.PaymentDomainValidationException;

/**
 * Immutable deduplication record representing an inbound domain event whose processing has completed.
 * <p>
 * {@code eventId} maps to {@code processed_events.event_id PRIMARY KEY} and tracks Kafka event deduplication,
 * whereas {@code orderId} records the associated order identifier without a uniqueness constraint on
 * {@code processed_events} (allowing duplicate events carrying distinct {@code eventId}s for an already-settled
 * order to be recorded and skipped).
 */
public record ProcessedEvent(
		UUID eventId,
		UUID orderId,
		String eventType,
		Instant processedAt
) {

	public static final int MAX_EVENT_TYPE_LENGTH = 128;
	public static final String ORDER_CREATED_EVENT_TYPE = "order.created";

	public ProcessedEvent {
		if (eventId == null) {
			throw new PaymentDomainValidationException("eventId must not be null");
		}
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		if (eventType == null || eventType.isBlank()) {
			throw new PaymentDomainValidationException("eventType must not be null or blank");
		}
		if (!eventType.strip().equals(eventType)) {
			throw new PaymentDomainValidationException(
					"eventType must not contain leading or trailing whitespace"
			);
		}
		if (eventType.length() > MAX_EVENT_TYPE_LENGTH) {
			throw new PaymentDomainValidationException(
					"eventType must not exceed " + MAX_EVENT_TYPE_LENGTH + " characters"
			);
		}
		if (processedAt == null) {
			throw new PaymentDomainValidationException("processedAt must not be null");
		}
		processedAt = processedAt.truncatedTo(ChronoUnit.MICROS);
	}

	public static ProcessedEvent of(UUID eventId, UUID orderId, String eventType, Instant processedAt) {
		return new ProcessedEvent(eventId, orderId, eventType, processedAt);
	}

	public static ProcessedEvent orderCreated(UUID eventId, UUID orderId, Instant processedAt) {
		return new ProcessedEvent(eventId, orderId, ORDER_CREATED_EVENT_TYPE, processedAt);
	}

}
