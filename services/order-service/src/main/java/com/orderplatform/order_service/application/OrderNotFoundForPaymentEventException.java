package com.orderplatform.order_service.application;

import java.util.UUID;

/**
 * Indicates that no order was found for a payment outcome event. The message may include the order ID but must not
 * include raw amounts, currencies, or other payload values.
 */
public class OrderNotFoundForPaymentEventException extends RuntimeException {

	private final UUID orderId;

	public OrderNotFoundForPaymentEventException(UUID orderId) {
		super("Order not found for payment event (orderId=" + orderId + ")");
		this.orderId = orderId;
	}

	public UUID orderId() {
		return orderId;
	}

}