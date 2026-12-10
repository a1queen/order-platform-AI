package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

/**
 * Rules for monetary amounts stored in PostgreSQL NUMERIC(19, 4) columns.
 * All validation checks operate in O(1) without scaling or expanding exponents.
 */
public final class MonetaryAmount {

	public static final int MAX_SCALE = 4;
	public static final BigDecimal MAX_VALUE = new BigDecimal("999999999999999.9999");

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
