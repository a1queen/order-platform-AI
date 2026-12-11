package com.orderplatform.order_service.infrastructure.outbox;

@FunctionalInterface
public interface OutboxEventSender {

	void send(OutboxMessage message);

}
