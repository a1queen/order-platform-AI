package com.orderplatform.payment_service.application.event;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentStatus;

final class PaymentEvents {

	private PaymentEvents() {
	}

	static Instant validateAndNormalizeOccurredAt(
			UUID eventId,
			UUID orderId,
			Instant occurredAt,
			Payment payment,
			PaymentStatus expectedStatus
	) {
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(orderId, "orderId must not be null");
		Objects.requireNonNull(payment, "payment must not be null");
		Objects.requireNonNull(expectedStatus, "expectedStatus must not be null");
		if (!orderId.equals(payment.orderId())) {
			throw new IllegalArgumentException("orderId must match payment.orderId");
		}
		if (payment.status() != expectedStatus) {
			throw new IllegalArgumentException("payment status must be " + expectedStatus.name());
		}
		Instant normalizedOccurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null")
				.truncatedTo(ChronoUnit.MICROS);
		if (!normalizedOccurredAt.equals(payment.createdAt().truncatedTo(ChronoUnit.MICROS))) {
			throw new IllegalArgumentException("occurredAt must match payment.createdAt");
		}
		return normalizedOccurredAt;
	}

}
