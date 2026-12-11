package com.orderplatform.order_service.api.error;

import java.net.URI;

public final class ProblemTypes {

	public static final URI VALIDATION_ERROR = URI.create("urn:order-platform:problem:validation-error");
	public static final URI MALFORMED_REQUEST = URI.create("urn:order-platform:problem:malformed-request");
	public static final URI INTERNAL_ERROR = URI.create("urn:order-platform:problem:internal-error");

	private ProblemTypes() {
	}

}
