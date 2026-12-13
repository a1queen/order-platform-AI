package com.orderplatform.payment_service.api.error;

import java.net.URI;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.context.request.ServletWebRequest;

import static org.assertj.core.api.Assertions.assertThat;

class ApiExceptionHandlerTest {

	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");

	private final ApiExceptionHandler handler = new ApiExceptionHandler();

	@Test
	void populatesProblemDetailInstanceForValidRequestUri() {
		MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/payments/" + ORDER_ID);
		ServletWebRequest webRequest = new ServletWebRequest(request);

		ResponseEntity<Object> response = handler.handlePaymentNotFound(
				new PaymentNotFoundException(ORDER_ID),
				webRequest
		);

		assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
		ProblemDetail problem = (ProblemDetail) response.getBody();
		assertThat(problem.getInstance()).isEqualTo(URI.create("/api/v1/payments/" + ORDER_ID));
	}

	@Test
	void omitsInstanceGracefullyWhenRequestUriIsMalformedInsteadOfThrowing() {
		MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/payments/bad uri with spaces");
		ServletWebRequest webRequest = new ServletWebRequest(request);

		ResponseEntity<Object> response = handler.handlePaymentNotFound(
				new PaymentNotFoundException(ORDER_ID),
				webRequest
		);

		assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
		ProblemDetail problem = (ProblemDetail) response.getBody();
		assertThat(problem.getType()).isEqualTo(ProblemTypes.PAYMENT_NOT_FOUND);
		assertThat(problem.getInstance()).isNull();
	}

}
