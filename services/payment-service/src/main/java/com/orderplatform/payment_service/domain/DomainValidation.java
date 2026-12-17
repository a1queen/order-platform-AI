package com.orderplatform.payment_service.domain;

import java.util.Objects;

final class DomainValidation {

	private DomainValidation() {
	}

	static String requireTrimmedText(String fieldName, String value, int maxLength) {
		validateArguments(fieldName, maxLength);
		return requireTrimmedText(fieldName, value, maxLength, fieldName + " must not be null or blank");
	}

	static String requireTrimmedText(String fieldName, String value, int maxLength, String blankMessage) {
		validateArguments(fieldName, maxLength);
		Objects.requireNonNull(blankMessage, "blankMessage must not be null");
		if (blankMessage.isBlank()) {
			throw new IllegalArgumentException("blankMessage must not be blank");
		}
		if (value == null || value.isBlank()) {
			throw new PaymentDomainValidationException(blankMessage);
		}
		return validateTrimmedMaxLength(fieldName, value, maxLength);
	}

	static String validateOptionalTrimmedText(String fieldName, String value, int maxLength) {
		validateArguments(fieldName, maxLength);
		if (value == null) {
			return null;
		}
		if (value.isBlank()) {
			throw new PaymentDomainValidationException(fieldName + " must not be blank");
		}
		return validateTrimmedMaxLength(fieldName, value, maxLength);
	}

	private static void validateArguments(String fieldName, int maxLength) {
		Objects.requireNonNull(fieldName, "fieldName must not be null");
		if (fieldName.isBlank()) {
			throw new IllegalArgumentException("fieldName must not be blank");
		}
		if (maxLength <= 0) {
			throw new IllegalArgumentException("maxLength must be positive");
		}
	}

	private static String validateTrimmedMaxLength(String fieldName, String value, int maxLength) {
		if (!value.strip().equals(value)) {
			throw new PaymentDomainValidationException(
					fieldName + " must not contain leading or trailing whitespace"
			);
		}
		if (value.length() > maxLength) {
			throw new PaymentDomainValidationException(
					fieldName + " must not exceed " + maxLength + " characters"
			);
		}
		return value;
	}

}
