package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Rules for monetary amounts stored in PostgreSQL NUMERIC(19, 4) columns.
 * All validation checks operate in O(1) without scaling or expanding exponents.
 */
public final class MonetaryAmount {

	public static final int MAX_SCALE = 4;
	public static final BigDecimal MAX_VALUE = new BigDecimal("999999999999999.9999");

	private static final String POSITIVE_MESSAGE = "must be greater than 0";
	private static final String MAX_SCALE_MESSAGE = "must have at most " + MAX_SCALE + " decimal places";
	private static final String MAX_VALUE_MESSAGE = "must be at most " + MAX_VALUE.toPlainString();

	private MonetaryAmount() {
	}

	public static boolean isPositive(BigDecimal value) {
		return value != null && value.signum() > 0;
	}

	public static boolean hasAllowedScale(BigDecimal value) {
		return value != null && value.scale() <= MAX_SCALE;
	}

	public static boolean isWithinMax(BigDecimal value) {
		return value != null && value.compareTo(MAX_VALUE) <= 0;
	}

	public static List<String> validate(BigDecimal value) {
		Objects.requireNonNull(value, "value must not be null");
		boolean positive = isPositive(value);
		boolean allowedScale = hasAllowedScale(value);
		boolean withinMax = isWithinMax(value);
		if (positive && allowedScale && withinMax) {
			return List.of();
		}
		List<String> violations = new ArrayList<>(3);
		if (!positive) {
			violations.add(POSITIVE_MESSAGE);
		}
		if (!allowedScale) {
			violations.add(MAX_SCALE_MESSAGE);
		}
		if (!withinMax) {
			violations.add(MAX_VALUE_MESSAGE);
		}
		return List.copyOf(violations);
	}

	public static BigDecimal normalize(BigDecimal value) {
		Objects.requireNonNull(value, "value must not be null");
		if (!isPositive(value)) {
			throw new IllegalArgumentException("Monetary amount must be greater than 0");
		}
		if (!hasAllowedScale(value)) {
			throw new IllegalArgumentException("Monetary amount must have at most " + MAX_SCALE + " decimal places");
		}
		if (!isWithinMax(value)) {
			throw new IllegalArgumentException("Monetary amount exceeds maximum allowed value of " + MAX_VALUE.toPlainString());
		}
		return value.setScale(MAX_SCALE, RoundingMode.UNNECESSARY);
	}

}
