package com.orderplatform.order_service.infrastructure.outbox;

public class OutboxPublishException extends RuntimeException {

	public OutboxPublishException(String message, Throwable cause) {
		super(message, cause);
	}

}
