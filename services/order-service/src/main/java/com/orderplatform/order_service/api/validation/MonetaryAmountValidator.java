package com.orderplatform.order_service.api.validation;

import java.math.BigDecimal;
import java.util.List;

import com.orderplatform.order_service.domain.MonetaryAmount;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public final class MonetaryAmountValidator implements ConstraintValidator<ValidMonetaryAmount, BigDecimal> {

	@Override
	public boolean isValid(BigDecimal value, ConstraintValidatorContext context) {
		if (value == null) {
			return true;
		}

		List<String> violations = MonetaryAmount.validate(value);
		if (violations.isEmpty()) {
			return true;
		}

		context.disableDefaultConstraintViolation();
		for (String message : violations) {
			context.buildConstraintViolationWithTemplate(message)
					.addConstraintViolation();
		}
		return false;
	}

}
