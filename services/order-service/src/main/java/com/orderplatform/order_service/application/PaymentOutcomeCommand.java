package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record PaymentOutcomeCommand(
		UUID eventId,
		UUID orderId,
		UUID paymentId,
		PaymentOutcome outcome,
		BigDecimal amount,
		String currency,
		Instant occurredAt
) {

	public PaymentOutcomeCommand {
		Objects.requireNonNull(eventId, "eventId");
		Objects.requireNonNull(orderId, "orderId");
		Objects.requireNonNull(paymentId, "paymentId");
		Objects.requireNonNull(outcome, "outcome");
		Objects.requireNonNull(amount, "amount");
		Objects.requireNonNull(currency, "currency");
		Objects.requireNonNull(occurredAt, "occurredAt");
	}

}