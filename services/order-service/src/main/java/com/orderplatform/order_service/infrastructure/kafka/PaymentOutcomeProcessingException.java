package com.orderplatform.order_service.infrastructure.kafka;

import java.util.regex.Pattern;

public class PaymentOutcomeProcessingException extends RuntimeException {

	private static final Pattern SAFE_CODE_PATTERN = Pattern.compile("[A-Z][A-Z0-9_-]{0,63}");

	private final String errorCode;

	public PaymentOutcomeProcessingException(String errorCode) {
		super("Payment outcome processing failed: " + safeCode(errorCode));
		this.errorCode = safeCode(errorCode);
	}

	public String errorCode() {
		return errorCode;
	}

	private static String safeCode(String errorCode) {
		return errorCode != null && SAFE_CODE_PATTERN.matcher(errorCode).matches()
				? errorCode
				: "PAYMENT_OUTCOME_HANDLER_FAILURE";
	}

	public static final class NonRetryable extends PaymentOutcomeProcessingException {

		public NonRetryable(String errorCode) {
			super(errorCode);
		}

	}

}