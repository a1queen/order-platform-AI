package com.orderplatform.order_service.api.error;

import java.lang.reflect.Method;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.api.OrderController;
import com.orderplatform.order_service.api.dto.CreateOrderRequest;
import com.orderplatform.order_service.application.OrderNotFoundException;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.DefaultMessageSourceResolvable;
import org.springframework.core.MethodParameter;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.mock.http.MockHttpInputMessage;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.validation.BeanPropertyBindingResult;
import org.springframework.validation.FieldError;
import org.springframework.validation.ObjectError;
import org.springframework.validation.method.MethodValidationResult;
import org.springframework.validation.method.ParameterValidationResult;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.context.request.ServletWebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class ApiExceptionHandlerTest {

	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final String CORRELATION_HEADER = "X-Correlation-Id";

	private final ApiExceptionHandler handler = new ApiExceptionHandler();

	@Test
	void populatesProblemDetailInstanceForValidRequestUri() {
		MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/v1/orders/" + ORDER_ID);
		ServletWebRequest webRequest = new ServletWebRequest(request);

		ResponseEntity<Object> response = handler.handleOrderNotFound(
				new OrderNotFoundException(ORDER_ID),
				webRequest
		);

		assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
		ProblemDetail problem = (ProblemDetail) response.getBody();
		assertThat(problem.getType()).isEqualTo(ProblemTypes.ORDER_NOT_FOUND);
		assertThat(problem.getTitle()).isEqualTo("Order not found");
		assertThat(problem.getInstance()).isEqualTo(URI.create("/api/v1/orders/" + ORDER_ID));
	}

	@Test
	void omitsInstanceGracefullyWhenRequestUriIsMalformedInsteadOfThrowing() {
		String malformedUri = "/api/v1/orders/bad uri with spaces";
		MockHttpServletRequest request = new MockHttpServletRequest("GET", malformedUri);
		ServletWebRequest webRequest = new ServletWebRequest(request);

		ResponseEntity<Object> response = handler.handleOrderNotFound(
				new OrderNotFoundException(ORDER_ID),
				webRequest
		);

		assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
		ProblemDetail problem = (ProblemDetail) response.getBody();
		assertThat(problem.getType()).isEqualTo(ProblemTypes.ORDER_NOT_FOUND);
		assertThat(problem.getInstance()).isNull();
		assertThat(problem.getDetail()).doesNotContain(malformedUri);
		assertThat(problem.toString()).doesNotContain(malformedUri);
	}

	@Test
	void omitsInstanceWhenRequestUriIsNullOrBlank() {
		MockHttpServletRequest nullUriRequest = new MockHttpServletRequest("GET", "/api/v1/orders/" + ORDER_ID);
		nullUriRequest.setRequestURI(null);
		assertThat(nullUriRequest.getRequestURI()).isNull();

		for (MockHttpServletRequest request : List.of(
				nullUriRequest,
				new MockHttpServletRequest("GET", ""),
				new MockHttpServletRequest("GET", "   ")
		)) {
			ResponseEntity<Object> response = handler.handleOrderNotFound(
					new OrderNotFoundException(ORDER_ID),
					new ServletWebRequest(request)
			);

			assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
			ProblemDetail problem = (ProblemDetail) response.getBody();
			assertThat(problem).isNotNull();
			assertThat(problem.getType()).isEqualTo(ProblemTypes.ORDER_NOT_FOUND);
			assertThat(problem.getInstance()).isNull();
		}
	}

	@Test
	void forwardsHeadersAndBuildsValidationProblemForTypeMismatch() throws Exception {
		Method getOrder = OrderController.class.getMethod("getOrder", UUID.class);
		MethodParameter idParam = new MethodParameter(getOrder, 0);
		MethodArgumentTypeMismatchException ex = new MethodArgumentTypeMismatchException(
				"not-a-uuid",
				UUID.class,
				"id",
				idParam,
				new IllegalArgumentException("bad uuid")
		);
		HttpHeaders headers = headersWithCorrelation("corr-type");
		ServletWebRequest webRequest = new ServletWebRequest(new MockHttpServletRequest("GET", "/api/v1/orders/not-a-uuid"));

		ResponseEntity<Object> response = handler.handleTypeMismatch(ex, headers, HttpStatus.BAD_REQUEST, webRequest);

		assertValidationProblemResponse(
				response,
				"corr-type",
				URI.create("/api/v1/orders/not-a-uuid"),
				List.of(new FieldViolation("id", "invalid value format"))
		);
	}

	@Test
	void forwardsHeadersForMissingRequestHeader() throws Exception {
		Method createOrder = OrderController.class.getMethod("createOrder", String.class, CreateOrderRequest.class);
		MethodParameter headerParam = new MethodParameter(createOrder, 0);
		MissingRequestHeaderException ex = new MissingRequestHeaderException(
				OrderController.IDEMPOTENCY_KEY_HEADER,
				headerParam
		);
		HttpHeaders headers = headersWithCorrelation("corr-header");
		ServletWebRequest webRequest = new ServletWebRequest(new MockHttpServletRequest("POST", "/api/v1/orders"));

		ResponseEntity<Object> response = handler.handleServletRequestBindingException(
				ex,
				headers,
				HttpStatus.BAD_REQUEST,
				webRequest
		);

		assertValidationProblemResponse(
				response,
				"corr-header",
				URI.create("/api/v1/orders"),
				List.of(new FieldViolation(OrderController.IDEMPOTENCY_KEY_HEADER, "required header is missing"))
		);
	}

	@Test
	void forwardsHeadersAndUsesFallbackMessageForMethodArgumentNotValid() throws Exception {
		Method createOrder = OrderController.class.getMethod("createOrder", String.class, CreateOrderRequest.class);
		MethodParameter bodyParam = new MethodParameter(createOrder, 1);
		BeanPropertyBindingResult bindingResult = new BeanPropertyBindingResult(new Object(), "createOrderRequest");
		bindingResult.addError(new FieldError("createOrderRequest", "currency", null, false, null, null, null));
		bindingResult.addError(new ObjectError("createOrderRequest", null, null, null));
		MethodArgumentNotValidException ex = new MethodArgumentNotValidException(bodyParam, bindingResult);
		HttpHeaders headers = headersWithCorrelation("corr-valid");
		ServletWebRequest webRequest = new ServletWebRequest(new MockHttpServletRequest("POST", "/api/v1/orders"));

		ResponseEntity<Object> response = handler.handleMethodArgumentNotValid(
				ex,
				headers,
				HttpStatus.BAD_REQUEST,
				webRequest
		);

		assertValidationProblemResponse(
				response,
				"corr-valid",
				URI.create("/api/v1/orders"),
				List.of(
						new FieldViolation("createOrderRequest", "invalid value"),
						new FieldViolation("currency", "invalid value")
				)
		);
	}

	@Test
	void forwardsHeadersAndResolvesAnnotationParameterNamesForHandlerMethodValidation() throws Exception {
		Method listOrders = OrderController.class.getMethod(
				"listOrders", UUID.class, OrderStatus.class, int.class, String.class
		);
		Method createOrder = OrderController.class.getMethod("createOrder", String.class, CreateOrderRequest.class);
		Method getOrder = OrderController.class.getMethod("getOrder", UUID.class);

		MethodParameter limitParam = new MethodParameter(listOrders, 2);
		MethodParameter headerParam = new MethodParameter(createOrder, 0);
		MethodParameter pathParam = new MethodParameter(getOrder, 0);

		ParameterValidationResult limitResult = new ParameterValidationResult(
				limitParam,
				0,
				List.of(new DefaultMessageSourceResolvable(new String[] { "Min" }, null, "must be at least 1")),
				null, null, null, null
		);
		ParameterValidationResult headerResult = new ParameterValidationResult(
				headerParam,
				" ",
				List.of(new DefaultMessageSourceResolvable(new String[] { "NotBlank" }, null, null)),
				null, null, null, null
		);
		ParameterValidationResult pathResult = new ParameterValidationResult(
				pathParam,
				null,
				List.of(new DefaultMessageSourceResolvable(new String[] { "Valid" }, null, "must be valid")),
				null, null, null, null
		);

		MethodValidationResult validationResult = MethodValidationResult.create(
				new Object(),
				listOrders,
				List.of(limitResult, headerResult, pathResult)
		);
		HandlerMethodValidationException ex = new HandlerMethodValidationException(validationResult);
		HttpHeaders headers = headersWithCorrelation("corr-method");
		ServletWebRequest webRequest = new ServletWebRequest(new MockHttpServletRequest("GET", "/api/v1/orders"));

		ResponseEntity<Object> response = handler.handleHandlerMethodValidationException(
				ex,
				headers,
				HttpStatus.BAD_REQUEST,
				webRequest
		);

		assertValidationProblemResponse(
				response,
				"corr-method",
				URI.create("/api/v1/orders"),
				List.of(
						new FieldViolation("Idempotency-Key", "invalid value"),
						new FieldViolation("id", "must be valid"),
						new FieldViolation("limit", "must be at least 1")
				)
		);
	}

	@Test
	void forwardsHeadersForHttpMessageNotReadableDatabindAndMalformedJson() {
		JsonMapper mapper = JsonMapper.builder().build();
		DatabindException databindEx = catchThrowableOfType(
				DatabindException.class,
				() -> mapper.readValue("{\"customerId\":\"not-a-uuid\"}", CreateOrderRequest.class)
		);
		assertThat(databindEx).isNotNull();

		HttpMessageNotReadableException databindWrapper = new HttpMessageNotReadableException(
				"Invalid field",
				databindEx,
				new MockHttpInputMessage("{}".getBytes(StandardCharsets.UTF_8))
		);
		HttpHeaders databindHeaders = headersWithCorrelation("corr-databind");
		ServletWebRequest webRequest = new ServletWebRequest(new MockHttpServletRequest("POST", "/api/v1/orders"));

		ResponseEntity<Object> databindResponse = handler.handleHttpMessageNotReadable(
				databindWrapper,
				databindHeaders,
				HttpStatus.BAD_REQUEST,
				webRequest
		);

		assertValidationProblemResponse(
				databindResponse,
				"corr-databind",
				URI.create("/api/v1/orders"),
				List.of(new FieldViolation("customerId", "invalid value format"))
		);

		HttpMessageNotReadableException malformedWrapper = new HttpMessageNotReadableException(
				"Malformed JSON",
				new MockHttpInputMessage("{".getBytes(StandardCharsets.UTF_8))
		);
		HttpHeaders malformedHeaders = headersWithCorrelation("corr-malformed");

		ResponseEntity<Object> malformedResponse = handler.handleHttpMessageNotReadable(
				malformedWrapper,
				malformedHeaders,
				HttpStatus.BAD_REQUEST,
				webRequest
		);

		assertThat(malformedResponse.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
		assertThat(malformedResponse.getHeaders().getFirst(CORRELATION_HEADER)).isEqualTo("corr-malformed");
		ProblemDetail problem = (ProblemDetail) malformedResponse.getBody();
		assertThat(problem).isNotNull();
		assertThat(problem.getType()).isEqualTo(ProblemTypes.MALFORMED_REQUEST);
		assertThat(problem.getTitle()).isEqualTo("Malformed request");
		assertThat(problem.getInstance()).isEqualTo(URI.create("/api/v1/orders"));
	}

	private static HttpHeaders headersWithCorrelation(String correlationId) {
		HttpHeaders headers = new HttpHeaders();
		headers.add(CORRELATION_HEADER, correlationId);
		return headers;
	}

	private static void assertValidationProblemResponse(
			ResponseEntity<Object> response,
			String expectedCorrelationId,
			URI expectedInstance,
			List<FieldViolation> expectedErrors
	) {
		assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
		assertThat(response.getHeaders().getFirst(CORRELATION_HEADER)).isEqualTo(expectedCorrelationId);
		assertThat(response.getBody()).isInstanceOf(ProblemDetail.class);
		ProblemDetail problem = (ProblemDetail) response.getBody();
		assertThat(problem.getType()).isEqualTo(ProblemTypes.VALIDATION_ERROR);
		assertThat(problem.getTitle()).isEqualTo("Validation failed");
		assertThat(problem.getDetail()).isEqualTo("The request contains invalid values.");
		assertThat(problem.getInstance()).isEqualTo(expectedInstance);
		assertThat(problem.getProperties()).containsEntry("errors", expectedErrors);
	}

}
