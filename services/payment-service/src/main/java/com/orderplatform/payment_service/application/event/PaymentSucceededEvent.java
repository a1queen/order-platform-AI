package com.orderplatform.payment_service.application.event;

import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentStatus;

public record PaymentSucceededEvent(
		UUID eventId,
		UUID orderId,
		Instant occurredAt,
		Payment payment
) implements PaymentEvent {

	public static final String EVENT_TYPE = "payment.succeeded";
	public static final int SCHEMA_VERSION = 1;

	public PaymentSucceededEvent {
		occurredAt = PaymentEvents.validateAndNormalizeOccurredAt(
				eventId,
				orderId,
				occurredAt,
				payment,
				PaymentStatus.SUCCEEDED
		);
	}

	@Override
	public String eventType() {
		return EVENT_TYPE;
	}

	@Override
	public int schemaVersion() {
		return SCHEMA_VERSION;
	}

}