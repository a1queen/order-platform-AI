package com.orderplatform.order_service.api.error;

import java.net.URI;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import com.orderplatform.order_service.api.pagination.InvalidOrderCursorException;
import com.orderplatform.order_service.application.IdempotencyKeyConflictException;
import com.orderplatform.order_service.application.OrderNotFoundException;
import com.orderplatform.order_service.domain.OrderValidationException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.TypeMismatchException;
import org.springframework.context.MessageSourceResolvable;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.Errors;
import org.springframework.validation.FieldError;
import org.springframework.validation.ObjectError;
import org.springframework.validation.method.ParameterErrors;
import org.springframework.validation.method.ParameterValidationResult;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.ServletRequestBindingException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DatabindException;

@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

	private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

	private static final Comparator<FieldViolation> VIOLATION_ORDER = Comparator
			.comparing(FieldViolation::field)
			.thenComparing(FieldViolation::message);

	@ExceptionHandler(OrderValidationException.class)
	public ResponseEntity<Object> handleOrderValidation(OrderValidationException ex, WebRequest request) {
		List<FieldViolation> errors = ex.getViolations().stream()
				.map(v -> new FieldViolation(v.field(), v.message()))
				.sorted(VIOLATION_ORDER)
				.toList();
		return validationProblemResponse(ex, errors, request);
	}

	@ExceptionHandler(IdempotencyKeyConflictException.class)
	public ResponseEntity<Object> handleIdempotencyKeyConflict(
			IdempotencyKeyConflictException ex,
			WebRequest request
	) {
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.CONFLICT,
				"The Idempotency-Key has already been used with a different request payload."
		);
		problem.setType(ProblemTypes.IDEMPOTENCY_KEY_CONFLICT);
		problem.setTitle("Idempotency key conflict");
		return handleExceptionInternal(ex, problem, new HttpHeaders(), HttpStatus.CONFLICT, request);
	}

	@ExceptionHandler(OrderNotFoundException.class)
	public ResponseEntity<Object> handleOrderNotFound(OrderNotFoundException ex, WebRequest request) {
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.NOT_FOUND,
				"Order with id '" + ex.getOrderId() + "' was not found."
		);
		problem.setType(ProblemTypes.ORDER_NOT_FOUND);
		problem.setTitle("Order not found");
		return handleExceptionInternal(ex, problem, new HttpHeaders(), HttpStatus.NOT_FOUND, request);
	}

	@ExceptionHandler(InvalidOrderCursorException.class)
	public ResponseEntity<Object> handleInvalidOrderCursor(InvalidOrderCursorException ex, WebRequest request) {
		return validationProblemResponse(
				ex,
				List.of(new FieldViolation("cursor", "must be a valid opaque cursor")),
				request
		);
	}

	@Override
	protected ResponseEntity<Object> handleMethodArgumentNotValid(
			MethodArgumentNotValidException ex,
			HttpHeaders headers,
			HttpStatusCode status,
			WebRequest request
	) {
		List<FieldViolation> errors = extractBindingErrors(ex.getBindingResult());
		return validationProblemResponse(ex, errors, request);
	}

	@Override
	protected ResponseEntity<Object> handleHandlerMethodValidationException(
			HandlerMethodValidationException ex,
			HttpHeaders headers,
			HttpStatusCode status,
			WebRequest request
	) {
		List<FieldViolation> errors = new ArrayList<>();
		for (ParameterValidationResult result : ex.getParameterValidationResults()) {
			if (result instanceof ParameterErrors parameterErrors) {
				errors.addAll(extractBindingErrors(parameterErrors));
			}
			else {
				String fieldName = resolveParameterName(result.getMethodParameter());
				for (MessageSourceResolvable resolvable : result.getResolvableErrors()) {
					String message = (resolvable.getDefaultMessage() != null)
							? resolvable.getDefaultMessage()
							: "invalid value";
					errors.add(new FieldViolation(fieldName, message));
				}
			}
		}
		errors.sort(VIOLATION_ORDER);
		return validationProblemResponse(ex, errors, request);
	}

	@Override
	protected ResponseEntity<Object> handleServletRequestBindingException(
			ServletRequestBindingException ex,
			HttpHeaders headers,
			HttpStatusCode status,
			WebRequest request
	) {
		if (ex instanceof MissingRequestHeaderException missingHeader) {
			List<FieldViolation> errors = List.of(
					new FieldViolation(missingHeader.getHeaderName(), "required header is missing")
			);
			return validationProblemResponse(ex, errors, request);
		}
		return super.handleServletRequestBindingException(ex, headers, status, request);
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
		List<FieldViolation> errors = List.of(new FieldViolation(fieldName, "invalid value format"));
		return validationProblemResponse(ex, errors, request);
	}

	@Override
	protected ResponseEntity<Object> handleHttpMessageNotReadable(
			HttpMessageNotReadableException ex,
			HttpHeaders headers,
			HttpStatusCode status,
			WebRequest request
	) {
		Throwable cause = ex.getCause();
		if (cause instanceof DatabindException databindEx) {
			String path = formatJacksonPath(databindEx.getPath());
			if (!path.isEmpty()) {
				List<FieldViolation> errors = List.of(new FieldViolation(path, "invalid value format"));
				return validationProblemResponse(ex, errors, request);
			}
		}

		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.BAD_REQUEST,
				"Request body could not be read or is malformed JSON."
		);
		problem.setType(ProblemTypes.MALFORMED_REQUEST);
		problem.setTitle("Malformed request");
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
			problem.setInstance(URI.create(servletWebRequest.getRequest().getRequestURI()));
		}
		return super.createResponseEntity(body, headers, statusCode, request);
	}

	private ResponseEntity<Object> validationProblemResponse(
			Exception ex,
			List<FieldViolation> errors,
			WebRequest request
	) {
		ProblemDetail problem = ProblemDetail.forStatusAndDetail(
				HttpStatus.BAD_REQUEST,
				"The request contains invalid values."
		);
		problem.setType(ProblemTypes.VALIDATION_ERROR);
		problem.setTitle("Validation failed");
		problem.setProperty("errors", errors);
		return handleExceptionInternal(ex, problem, new HttpHeaders(), HttpStatus.BAD_REQUEST, request);
	}

	private static List<FieldViolation> extractBindingErrors(Errors errors) {
		List<FieldViolation> violations = new ArrayList<>();
		for (FieldError fieldError : errors.getFieldErrors()) {
			String message = (fieldError.getDefaultMessage() != null)
					? fieldError.getDefaultMessage()
					: "invalid value";
			violations.add(new FieldViolation(fieldError.getField(), message));
		}
		for (ObjectError globalError : errors.getGlobalErrors()) {
			String message = (globalError.getDefaultMessage() != null)
					? globalError.getDefaultMessage()
					: "invalid value";
			violations.add(new FieldViolation(globalError.getObjectName(), message));
		}
		violations.sort(VIOLATION_ORDER);
		return violations;
	}

	private static String resolveParameterName(MethodParameter parameter) {
		RequestHeader header = parameter.getParameterAnnotation(RequestHeader.class);
		if (header != null) {
			if (!header.value().isEmpty()) {
				return header.value();
			}
			if (!header.name().isEmpty()) {
				return header.name();
			}
		}
		PathVariable pathVariable = parameter.getParameterAnnotation(PathVariable.class);
		if (pathVariable != null) {
			if (!pathVariable.value().isEmpty()) {
				return pathVariable.value();
			}
			if (!pathVariable.name().isEmpty()) {
				return pathVariable.name();
			}
		}
		RequestParam requestParam = parameter.getParameterAnnotation(RequestParam.class);
		if (requestParam != null) {
			if (!requestParam.value().isEmpty()) {
				return requestParam.value();
			}
			if (!requestParam.name().isEmpty()) {
				return requestParam.name();
			}
		}
		return (parameter.getParameterName() != null) ? parameter.getParameterName() : "parameter";
	}

	private static String formatJacksonPath(List<JacksonException.Reference> path) {
		if (path == null || path.isEmpty()) {
			return "";
		}
		StringBuilder sb = new StringBuilder();
		for (JacksonException.Reference ref : path) {
			if (ref.getPropertyName() != null) {
				if (!sb.isEmpty()) {
					sb.append('.');
				}
				sb.append(ref.getPropertyName());
			}
			else if (ref.getIndex() >= 0) {
				sb.append('[').append(ref.getIndex()).append(']');
			}
		}
		return sb.toString();
	}

}
