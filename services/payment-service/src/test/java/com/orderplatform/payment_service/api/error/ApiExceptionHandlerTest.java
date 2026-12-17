package com.orderplatform.payment_service.api.error;

import java.net.URI;
import java.util.UUID;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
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
		String malformedUri = "/api/v1/payments/bad uri with spaces";
		MockHttpServletRequest request = new MockHttpServletRequest("GET", malformedUri);
		ServletWebRequest webRequest = new ServletWebRequest(request);

		Logger logger = (Logger) LoggerFactory.getLogger(ApiExceptionHandler.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.DEBUG);
		try {
			ResponseEntity<Object> response = handler.handlePaymentNotFound(
					new PaymentNotFoundException(ORDER_ID),
					webRequest
			);

			assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
			assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
			ProblemDetail problem = (ProblemDetail) response.getBody();
			assertThat(problem.getType()).isEqualTo(ProblemTypes.PAYMENT_NOT_FOUND);
			assertThat(problem.getInstance()).isNull();
			assertThat(problem.getDetail()).doesNotContain("bad uri with spaces", malformedUri);

			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.get(0);
			assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
			assertThat(event.getFormattedMessage())
					.isEqualTo("Omitting malformed request URI from ProblemDetail instance")
					.doesNotContain("bad uri with spaces", malformedUri);
			assertThat(event.getThrowableProxy()).isNull();
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

}
