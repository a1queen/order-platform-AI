package com.orderplatform.order_service.application;

import java.util.Objects;

public final class IdempotencyKeyConflictException extends RuntimeException {

	private final String idempotencyKey;

	public IdempotencyKeyConflictException(String idempotencyKey) {
		super("Idempotency-Key was already used with a different request payload");
		this.idempotencyKey = Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
	}

	public String getIdempotencyKey() {
		return idempotencyKey;
	}

}
