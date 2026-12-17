package com.orderplatform.payment_service.api.error;

import java.util.Objects;

public record FieldViolation(String field, String message) {

	public FieldViolation {
		Objects.requireNonNull(field, "field must not be null");
		Objects.requireNonNull(message, "message must not be null");
	}

}
