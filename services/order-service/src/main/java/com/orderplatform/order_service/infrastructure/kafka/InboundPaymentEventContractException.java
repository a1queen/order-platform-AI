package com.orderplatform.order_service.infrastructure.kafka;

import java.util.Set;
import java.util.regex.Pattern;

public class InboundPaymentEventContractException extends RuntimeException {

	private static final Pattern SAFE_CODE_PATTERN = Pattern.compile("[A-Z][A-Z0-9_-]{0,63}");
	private static final Pattern SAFE_RULE_PATTERN = Pattern.compile("[A-Za-z][A-Za-z0-9_-]{0,39}");
	private static final Set<String> SAFE_PATH_SEGMENTS = Set.of(
			"eventId", "eventType", "schemaVersion", "occurredAt", "aggregateId", "payload",
			"paymentId", "orderId", "amount", "currency", "provider", "providerReference",
			"failureReason", "status"
	);

	private final String errorCode;

	public InboundPaymentEventContractException(String errorCode) {
		super("Invalid payment event contract: " + safeCode(errorCode));
		this.errorCode = safeCode(errorCode);
	}

	private InboundPaymentEventContractException(String errorCode, String safeSchemaPath) {
		super("Invalid payment event contract at " + safeSchemaPath + ": " + safeCode(errorCode));
		this.errorCode = safeCode(errorCode);
	}

	public String errorCode() {
		return errorCode;
	}

	static InboundPaymentEventContractException schemaViolation(String instanceLocation, String ruleCode) {
		String safePath = sanitizeSchemaPath(instanceLocation);
		String safeRule = ruleCode != null && SAFE_RULE_PATTERN.matcher(ruleCode).matches()
				? ruleCode.toUpperCase(java.util.Locale.ROOT)
				: "UNKNOWN";
		return new InboundPaymentEventContractException("SCHEMA_" + safeRule, safePath);
	}

	private static String safeCode(String errorCode) {
		return errorCode != null && SAFE_CODE_PATTERN.matcher(errorCode).matches() ? errorCode : "CONTRACT_INVALID";
	}

	private static String sanitizeSchemaPath(String instanceLocation) {
		if (instanceLocation == null || instanceLocation.isBlank()) {
			return "/";
		}
		StringBuilder safePath = new StringBuilder();
		for (String segment : instanceLocation.split("/")) {
			if (segment.isEmpty()) {
				continue;
			}
			safePath.append('/');
			if (SAFE_PATH_SEGMENTS.contains(segment)) {
				safePath.append(segment);
			}
			else if (segment.matches("\\d+")) {
				safePath.append("[]");
			}
			else {
				safePath.append('*');
			}
		}
		return safePath.isEmpty() ? "/" : safePath.toString();
	}

}