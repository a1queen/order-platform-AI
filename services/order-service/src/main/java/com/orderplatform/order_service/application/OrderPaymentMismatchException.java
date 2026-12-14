package com.orderplatform.order_service.application;

import java.util.UUID;

/**
 * Indicates that a payment outcome does not match the order. The message may include the order ID and reason code but
 * must not include raw amounts, currencies, or other payload values.
 */
public class OrderPaymentMismatchException extends RuntimeException {

	private final UUID orderId;
	private final PaymentMismatchReason reason;

	public OrderPaymentMismatchException(UUID orderId, PaymentMismatchReason reason) {
		super("Payment mismatch for orderId=" + orderId + ", reason=" + reason.name());
		this.orderId = orderId;
		this.reason = reason;
	}

	public UUID orderId() {
		return orderId;
	}

	public PaymentMismatchReason reason() {
		return reason;
	}

}