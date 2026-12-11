package com.orderplatform.order_service.api.validation;

import com.orderplatform.order_service.domain.Order;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public final class CurrencyCodeValidator implements ConstraintValidator<ValidCurrency, String> {

	@Override
	public boolean isValid(String value, ConstraintValidatorContext context) {
		if (value == null) {
			return true;
		}
		return Order.isValidCurrency(value);
	}

}
