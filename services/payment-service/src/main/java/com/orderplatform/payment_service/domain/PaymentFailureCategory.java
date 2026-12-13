package com.orderplatform.payment_service.domain;

/**
 * Classification of payment domain and provider failures for retry vs. permanent handling.
 */
public enum PaymentFailureCategory {

	TRANSIENT,
	PERMANENT

}
