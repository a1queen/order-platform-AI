package com.orderplatform.order_service.domain;

import java.util.Objects;

public record ValidationViolation(String field, String message) {

	public ValidationViolation {
		Objects.requireNonNull(field, "field must not be null");
		Objects.requireNonNull(message, "message must not be null");
	}

}
