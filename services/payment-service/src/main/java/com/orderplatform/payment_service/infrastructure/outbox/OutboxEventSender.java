package com.orderplatform.payment_service.infrastructure.outbox;

@FunctionalInterface
public interface OutboxEventSender {

	void send(OutboxMessage message);

}