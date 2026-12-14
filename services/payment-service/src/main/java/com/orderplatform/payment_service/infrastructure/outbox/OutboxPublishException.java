package com.orderplatform.payment_service.infrastructure.outbox;

import java.util.Objects;

public final class OutboxPublishException extends RuntimeException {

	private final Code code;

	public OutboxPublishException(Code code) {
		super(Objects.requireNonNull(code, "code must not be null").name());
		this.code = code;
	}

	public Code code() {
		return code;
	}

	public enum Code {

		ACK_TIMEOUT,
		SEND_FAILED,
		INTERRUPTED

	}

}