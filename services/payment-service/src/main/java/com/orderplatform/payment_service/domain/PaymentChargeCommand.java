package com.orderplatform.payment_service.domain;

import java.util.UUID;

/**
 * Immutable command passed to an outbound payment provider strategy to charge an order.
 */
public record PaymentChargeCommand(
		UUID orderId,
		Money money,
		PaymentIdempotencyKey idempotencyKey
) {

	public PaymentChargeCommand {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		if (money == null) {
			throw new PaymentDomainValidationException("money must not be null");
		}
		if (idempotencyKey == null) {
			throw new PaymentDomainValidationException("idempotencyKey must not be null");
		}
	}

	public static PaymentChargeCommand forOrder(UUID orderId, Money money) {
		return new PaymentChargeCommand(orderId, money, PaymentIdempotencyKey.forOrder(orderId));
	}

}
