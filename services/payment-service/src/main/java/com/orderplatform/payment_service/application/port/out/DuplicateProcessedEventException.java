package com.orderplatform.payment_service.application.port.out;

import java.util.Objects;
import java.util.UUID;

/**
 * Thrown when inserting a {@code processed_events} record fails because {@code eventId} has already been
 * recorded ({@code processed_events.event_id PRIMARY KEY}).
 */
public final class DuplicateProcessedEventException extends DuplicatePaymentPersistenceException {

	private final UUID eventId;

	public DuplicateProcessedEventException(UUID eventId) {
		this(eventId, null);
	}

	public DuplicateProcessedEventException(UUID eventId, Throwable cause) {
		super("Event already processed for eventId: " + Objects.requireNonNull(eventId, "eventId must not be null"), cause);
		this.eventId = eventId;
	}

	public UUID eventId() {
		return eventId;
	}

}
