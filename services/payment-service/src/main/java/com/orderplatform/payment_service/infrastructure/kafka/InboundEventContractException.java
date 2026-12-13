package com.orderplatform.payment_service.infrastructure.kafka;

/**
 * Unchecked non-retryable exception raised when an inbound Kafka event violates header, JSON,
 * JSON Schema, format, or cross-field contract invariants.
 */
public class InboundEventContractException extends RuntimeException {

	public InboundEventContractException(String message) {
		super(message);
	}

	public InboundEventContractException(String message, Throwable cause) {
		super(message, cause);
	}

}
