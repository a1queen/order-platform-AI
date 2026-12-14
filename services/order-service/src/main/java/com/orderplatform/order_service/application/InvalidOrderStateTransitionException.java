package com.orderplatform.order_service.application;

import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;

/**
 * Indicates that a payment outcome cannot be applied to the order's current state. The message may include the order
 * ID, current status, and outcome but must not include raw amounts, currencies, or other payload values.
 */
public class InvalidOrderStateTransitionException extends RuntimeException {

	private final UUID orderId;
	private final OrderStatus currentStatus;
	private final PaymentOutcome outcome;

	public InvalidOrderStateTransitionException(UUID orderId, OrderStatus currentStatus, PaymentOutcome outcome) {
		super("Invalid order state transition (orderId=" + orderId + ", currentStatus=" + currentStatus.name()
				+ ", outcome=" + outcome.name() + ")");
		this.orderId = orderId;
		this.currentStatus = currentStatus;
		this.outcome = outcome;
	}

	public UUID orderId() {
		return orderId;
	}

	public OrderStatus currentStatus() {
		return currentStatus;
	}

	public PaymentOutcome outcome() {
		return outcome;
	}

}