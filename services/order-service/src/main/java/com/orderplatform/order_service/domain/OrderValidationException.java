package com.orderplatform.order_service.domain;

import java.util.List;
import java.util.Objects;

public final class OrderValidationException extends RuntimeException {

	private final List<ValidationViolation> violations;

	public OrderValidationException(List<ValidationViolation> violations) {
		super("Order validation failed");
		Objects.requireNonNull(violations, "violations must not be null");
		if (violations.isEmpty()) {
			throw new IllegalArgumentException("violations must not be empty");
		}
		this.violations = List.copyOf(violations);
	}

	public List<ValidationViolation> getViolations() {
		return violations;
	}

}
