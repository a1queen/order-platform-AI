package com.orderplatform.payment_service.api.error;

import java.net.URI;

public final class ProblemTypes {

	public static final URI VALIDATION_ERROR = URI.create("urn:order-platform:problem:validation-error");
	public static final URI PAYMENT_NOT_FOUND = URI.create("urn:order-platform:problem:payment-not-found");
	public static final URI INTERNAL_ERROR = URI.create("urn:order-platform:problem:internal-error");

	private ProblemTypes() {
	}

}
