package com.orderplatform.payment_service.application.port.out;

import java.util.Objects;
import java.util.UUID;

/**
 * Thrown when inserting a {@code payments} record fails because a payment for the same {@code orderId}
 * already exists ({@code payments.order_id UNIQUE}).
 * <p>
 * When encountered for a duplicate or concurrent event carrying a <em>different</em> {@code eventId},
 * callers must record only {@link ProcessedEvent} via {@link ProcessedEventRepository#insert(ProcessedEvent)}
 * in a separate short transaction and acknowledge the message so it does not loop indefinitely.
 */
public final class DuplicateOrderPaymentException extends DuplicatePaymentPersistenceException {

	private final UUID orderId;

	public DuplicateOrderPaymentException(UUID orderId) {
		this(orderId, null);
	}

	public DuplicateOrderPaymentException(UUID orderId, Throwable cause) {
		super("Payment already exists for orderId: " + Objects.requireNonNull(orderId, "orderId must not be null"), cause);
		this.orderId = orderId;
	}

	public UUID orderId() {
		return orderId;
	}

}
