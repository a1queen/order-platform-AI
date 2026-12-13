package com.orderplatform.payment_service.application.port.in;

import java.util.Objects;
import java.util.UUID;

/**
 * Raised when no settled payment record exists for the requested {@code orderId}.
 */
public class PaymentNotFoundException extends RuntimeException {

	private final UUID orderId;

	public PaymentNotFoundException(UUID orderId) {
		super("Payment for order '" + Objects.requireNonNull(orderId, "orderId must not be null") + "' was not found.");
		this.orderId = orderId;
	}

	public UUID getOrderId() {
		return orderId;
	}

}
