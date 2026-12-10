package com.orderplatform.order_service.application.port;

public final class DuplicateIdempotencyKeyException extends RuntimeException {

	private final String idempotencyKey;

	public DuplicateIdempotencyKeyException(String idempotencyKey, Throwable cause) {
		super("Order with idempotency key already exists", cause);
		this.idempotencyKey = idempotencyKey;
	}

	public String getIdempotencyKey() {
		return idempotencyKey;
	}

}
