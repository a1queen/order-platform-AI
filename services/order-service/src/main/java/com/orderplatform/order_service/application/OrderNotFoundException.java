package com.orderplatform.order_service.application;

import java.util.Objects;
import java.util.UUID;

public final class OrderNotFoundException extends RuntimeException {

	private final UUID orderId;

	public OrderNotFoundException(UUID orderId) {
		super("Order not found: " + Objects.requireNonNull(orderId, "orderId must not be null"));
		this.orderId = orderId;
	}

	public UUID getOrderId() {
		return orderId;
	}

}
