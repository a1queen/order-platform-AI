package com.orderplatform.payment_service.api.error;

import java.net.URI;
import java.util.List;

import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.TypeMismatchException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

	private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

	@ExceptionHandler(PaymentNotFoundException.class)
	public ResponseEntity<Object> handlePaymentNotFound(PaymentNotFoundException ex, WebRequest request) {
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.NOT_FOUND,
				"Payment for order '" + ex.getOrderId() + "' was not found."
		);
		problem.setType(ProblemTypes.PAYMENT_NOT_FOUND);
		problem.setTitle("Payment not found");
		return handleExceptionInternal(ex, problem, new HttpHeaders(), HttpStatus.NOT_FOUND, request);
	}

	@Override
	protected ResponseEntity<Object> handleTypeMismatch(
			TypeMismatchException ex,
			HttpHeaders headers,
			HttpStatusCode status,
			WebRequest request
	) {
		String fieldName = (ex instanceof MethodArgumentTypeMismatchException mismatch && mismatch.getName() != null)
				? mismatch.getName()
				: (ex.getPropertyName() != null ? ex.getPropertyName() : "parameter");
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.BAD_REQUEST,
				"The request contains invalid values."
		);
		problem.setType(ProblemTypes.VALIDATION_ERROR);
		problem.setTitle("Validation failed");
		problem.setProperty("errors", List.of(new FieldViolation(fieldName, "invalid value format")));
		return handleExceptionInternal(ex, problem, headers, HttpStatus.BAD_REQUEST, request);
	}

	@ExceptionHandler(Exception.class)
	public ResponseEntity<Object> handleUnexpectedException(Exception ex, WebRequest request) {
		log.error("Unhandled exception while processing request", ex);
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.INTERNAL_SERVER_ERROR,
				"An unexpected error occurred."
		);
		problem.setType(ProblemTypes.INTERNAL_ERROR);
		problem.setTitle("Internal server error");
		return handleExceptionInternal(ex, problem, new HttpHeaders(), HttpStatus.INTERNAL_SERVER_ERROR, request);
	}

	@Override
	protected ResponseEntity<Object> createResponseEntity(
			@Nullable Object body,
			HttpHeaders headers,
			HttpStatusCode statusCode,
			WebRequest request
	) {
		if (body instanceof ProblemDetail problem && problem.getInstance() == null
				&& request instanceof ServletWebRequest servletWebRequest) {
			String requestUri = servletWebRequest.getRequest().getRequestURI();
			if (requestUri != null) {
				try {
					problem.setInstance(URI.create(requestUri));
				}
				catch (IllegalArgumentException ex) {
					log.debug("Omitting malformed request URI from ProblemDetail instance: {}", requestUri, ex);
				}
			}
		}
		return super.createResponseEntity(body, headers, statusCode, request);
	}

}
