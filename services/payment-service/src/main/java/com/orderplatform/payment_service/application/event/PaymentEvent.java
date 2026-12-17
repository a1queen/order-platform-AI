package com.orderplatform.payment_service.application.event;

import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;

public sealed interface PaymentEvent permits PaymentSucceededEvent, PaymentFailedEvent {

	UUID eventId();

	UUID orderId();

	Instant occurredAt();

	Payment payment();

	String eventType();

	int schemaVersion();

}