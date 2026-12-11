package com.orderplatform.order_service.api.validation;

import java.math.BigDecimal;

import com.orderplatform.order_service.domain.MonetaryAmount;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public final class MonetaryAmountValidator implements ConstraintValidator<ValidMonetaryAmount, BigDecimal> {

	private static final String MAX_VALUE_MESSAGE = "must be at most " + MonetaryAmount.MAX_VALUE.toPlainString();
	private static final String MAX_SCALE_MESSAGE = "must have at most " + MonetaryAmount.MAX_SCALE + " decimal places";

	@Override
	public boolean isValid(BigDecimal value, ConstraintValidatorContext context) {
		if (value == null) {
			return true;
		}

		boolean valid = true;
		context.disableDefaultConstraintViolation();

		if (!MonetaryAmount.isPositive(value)) {
			context.buildConstraintViolationWithTemplate("must be greater than 0")
					.addConstraintViolation();
			valid = false;
		}
		if (!MonetaryAmount.hasAllowedScale(value)) {
			context.buildConstraintViolationWithTemplate(MAX_SCALE_MESSAGE)
					.addConstraintViolation();
			valid = false;
		}
		if (!MonetaryAmount.isWithinMax(value)) {
			context.buildConstraintViolationWithTemplate(MAX_VALUE_MESSAGE)
					.addConstraintViolation();
			valid = false;
		}

		return valid;
	}

}
