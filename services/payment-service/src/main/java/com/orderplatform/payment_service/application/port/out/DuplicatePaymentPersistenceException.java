package com.orderplatform.payment_service.application.port.out;

import java.util.Objects;

/**
 * Base runtime exception for unique-constraint persistence conflicts on {@code payments} or {@code processed_events}.
 */
public abstract sealed class DuplicatePaymentPersistenceException extends RuntimeException
		permits DuplicateOrderPaymentException, DuplicateProcessedEventException {

	protected DuplicatePaymentPersistenceException(String message) {
		super(Objects.requireNonNull(message, "message must not be null"));
	}

	protected DuplicatePaymentPersistenceException(String message, Throwable cause) {
		super(Objects.requireNonNull(message, "message must not be null"), cause);
	}

}
