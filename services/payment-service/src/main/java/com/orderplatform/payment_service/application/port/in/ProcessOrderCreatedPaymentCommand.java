package com.orderplatform.payment_service.application.port.in;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;

/**
 * Validated inbound command representing a consumed {@code order.created} event ready for payment processing.
 */
public record ProcessOrderCreatedPaymentCommand(
		UUID eventId,
		UUID orderId,
		Money money,
		Instant occurredAt
) {

	public ProcessOrderCreatedPaymentCommand {
		if (eventId == null) {
			throw new PaymentDomainValidationException("eventId must not be null");
		}
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		if (money == null) {
			throw new PaymentDomainValidationException("money must not be null");
		}
		if (occurredAt == null) {
			throw new PaymentDomainValidationException("occurredAt must not be null");
		}
		occurredAt = occurredAt.truncatedTo(ChronoUnit.MICROS);
	}

	/**
	 * Creates a command while enforcing {@link Money} scale, range, and ISO-4217 currency invariants.
	 */
	public static ProcessOrderCreatedPaymentCommand of(
			UUID eventId,
			UUID orderId,
			BigDecimal totalAmount,
			String currency,
			Instant occurredAt
	) {
		return new ProcessOrderCreatedPaymentCommand(
				eventId,
				orderId,
				Money.of(totalAmount, currency),
				occurredAt
		);
	}

}
