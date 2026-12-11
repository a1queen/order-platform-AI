package com.orderplatform.order_service.api;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.orderplatform.order_service.infrastructure.outbox.OutboxEventJsonSerializerTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.client.RestTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class CreateOrderIT extends AbstractOrderApiIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";
	private static final String PRODUCT_B = "33333333-3333-3333-3333-333333333333";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Test
	void createsOrderReturns201WithLocationPersistsRowsAndIgnoresClientTotal() {
		String bodyWithClientTotal = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "totalAmount": "1.0000",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.25 },
				    { "productId": "%s", "quantity": 3, "unitPrice": "0.3333" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_B);

		var exchangeResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, "idem-happy-1")
				.contentType(MediaType.APPLICATION_JSON)
				.body(bodyWithClientTotal)
				.exchange()
				.expectStatus().isCreated()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode json = jsonMapper.readTree(exchangeResult.getResponseBody());
		assertThat(json.get("id").isString()).isTrue();
		UUID orderId = UUID.fromString(json.get("id").asString());

		assertThat(exchangeResult.getResponseHeaders().getFirst(HttpHeaders.LOCATION))
				.isEqualTo("/api/v1/orders/" + orderId);

		assertThat(json.get("customerId").asString()).isEqualTo(CUSTOMER_ID);
		assertThat(json.get("currency").asString()).isEqualTo("EUR");
		assertThat(json.get("status").asString()).isEqualTo("CREATED");
		assertThat(json.get("totalAmount").isString()).isTrue();
		assertThat(json.get("totalAmount").asString()).isEqualTo("21.4999");

		String createdAtText = json.get("createdAt").asString();
		assertThat(createdAtText).endsWith("Z");
		Instant createdAt = Instant.parse(createdAtText);
		assertThat(createdAt).isBeforeOrEqualTo(Instant.now());

		JsonNode items = json.get("items");
		assertThat(items.isArray()).isTrue();
		assertThat(items.size()).isEqualTo(2);
		assertThat(items.get(0).get("productId").asString()).isEqualTo(PRODUCT_A);
		assertThat(items.get(0).get("quantity").asInt()).isEqualTo(2);
		assertThat(items.get(0).get("unitPrice").isString()).isTrue();
		assertThat(items.get(0).get("unitPrice").asString()).isEqualTo("10.2500");
		assertThat(items.get(1).get("productId").asString()).isEqualTo(PRODUCT_B);
		assertThat(items.get(1).get("quantity").asInt()).isEqualTo(3);
		assertThat(items.get(1).get("unitPrice").isString()).isTrue();
		assertThat(items.get(1).get("unitPrice").asString()).isEqualTo("0.3333");

		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(2);
		assertThat(countOutboxEvents()).isEqualTo(1);

		Map<String, Object> orderRow = jdbcClient.sql(
						"SELECT status, total_amount, idempotency_key, request_hash FROM orders WHERE id = ?")
				.param(orderId)
				.query()
				.singleRow();
		assertThat(orderRow.get("status")).isEqualTo("CREATED");
		assertThat((BigDecimal) orderRow.get("total_amount")).isEqualTo(new BigDecimal("21.4999"));
		assertThat(orderRow.get("idempotency_key")).isEqualTo("idem-happy-1");
		assertThat((String) orderRow.get("request_hash")).matches("^[0-9a-f]{64}$");

		Map<String, Object> outboxRow = jdbcClient.sql("""
				SELECT id, aggregate_type, aggregate_id, event_type, schema_version,
				       status, retry_count, published_at, last_error, payload::text AS payload_json
				FROM outbox_events
				WHERE aggregate_id = ?
				""")
				.param(orderId)
				.query()
				.singleRow();

		UUID eventId = (UUID) outboxRow.get("id");
		assertThat(outboxRow.get("aggregate_type")).isEqualTo("Order");
		assertThat(outboxRow.get("aggregate_id")).isEqualTo(orderId);
		assertThat(outboxRow.get("event_type")).isEqualTo("order.created");
		assertThat(outboxRow.get("schema_version")).isEqualTo(1);
		assertThat(outboxRow.get("status")).isEqualTo("PENDING");
		assertThat(outboxRow.get("retry_count")).isEqualTo(0);
		assertThat(outboxRow.get("published_at")).isNull();
		assertThat(outboxRow.get("last_error")).isNull();

		String payloadJson = (String) outboxRow.get("payload_json");
		OutboxEventJsonSerializerTest.assertConformsToOrderCreatedV1Schema(payloadJson);

		JsonNode outboxEnvelope = jsonMapper.readTree(payloadJson);
		assertThat(outboxEnvelope.get("eventId").asString()).isEqualTo(eventId.toString());
		assertThat(outboxEnvelope.get("eventType").asString()).isEqualTo("order.created");
		assertThat(outboxEnvelope.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(outboxEnvelope.get("aggregateId").asString()).isEqualTo(orderId.toString());
		assertThat(Instant.parse(outboxEnvelope.get("occurredAt").asString())).isEqualTo(createdAt);
		assertThat(outboxEnvelope.get("payload").get("orderId").asString()).isEqualTo(orderId.toString());
		assertThat(outboxEnvelope.get("payload").get("customerId").asString()).isEqualTo(CUSTOMER_ID);
		assertThat(outboxEnvelope.get("payload").get("currency").asString()).isEqualTo("EUR");
		assertThat(outboxEnvelope.get("payload").get("totalAmount").asString()).isEqualTo("21.4999");
		assertThat(outboxEnvelope.get("payload").get("status").asString()).isEqualTo("CREATED");
		assertThat(outboxEnvelope.get("payload").get("items")).isEqualTo(items);
	}

	@Test
	void accepts128CharacterIdempotencyKeyAnd100ItemsBoundaries() {
		String maxLengthKey = "k".repeat(128);
		String hundredItemsJson = buildRequestWithItemCount(100);

		restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, maxLengthKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(hundredItemsJson)
				.exchange()
				.expectStatus().isCreated()
				.expectBody()
				.jsonPath("$.totalAmount").isEqualTo("100.0000")
				.jsonPath("$.items.length()").isEqualTo(100);

		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(100);
		assertThat(countOutboxEvents()).isEqualTo(1);
	}

	@Test
	void rejectsMissingIdempotencyKeyWith400ProblemDetail() {
		assertValidationProblem(
				restClient.post()
						.uri(ORDERS_PATH)
						.contentType(MediaType.APPLICATION_JSON)
						.body(validSingleItemBody()),
				"Idempotency-Key"
		);
		assertThat(countOrders()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "   ", "\t" })
	void rejectsBlankIdempotencyKeyWith400ProblemDetail(String blankKey) {
		assertValidationProblem(
				restClient.post()
						.uri(ORDERS_PATH)
						.header(OrderController.IDEMPOTENCY_KEY_HEADER, blankKey)
						.contentType(MediaType.APPLICATION_JSON)
						.body(validSingleItemBody()),
				"Idempotency-Key"
		);
		assertThat(countOrders()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	@Test
	void rejects129CharacterIdempotencyKeyWith400ProblemDetail() {
		assertValidationProblem(
				restClient.post()
						.uri(ORDERS_PATH)
						.header(OrderController.IDEMPOTENCY_KEY_HEADER, "k".repeat(129))
						.contentType(MediaType.APPLICATION_JSON)
						.body(validSingleItemBody()),
				"Idempotency-Key"
		);
		assertThat(countOrders()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("invalidBodyPayloads")
	void rejectsInvalidRequestBodyWith400ProblemDetail(String scenario, String jsonBody, String expectedField) {
		assertValidationProblem(
				restClient.post()
						.uri(ORDERS_PATH)
						.header(OrderController.IDEMPOTENCY_KEY_HEADER, "idem-invalid-" + UUID.randomUUID())
						.contentType(MediaType.APPLICATION_JSON)
						.body(jsonBody),
				expectedField
		);
		assertThat(countOrders()).isZero();
		assertThat(countOrderItems()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	static Stream<Arguments> invalidBodyPayloads() {
		return Stream.of(
				Arguments.of(
						"missing customerId",
						"""
						{ "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(PRODUCT_A),
						"customerId"
				),
				Arguments.of(
						"invalid customerId UUID",
						"""
						{ "customerId": "not-a-uuid", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(PRODUCT_A),
						"customerId"
				),
				Arguments.of(
						"invalid productId UUID",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "not-a-uuid", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID),
						"items[0].productId"
				),
				Arguments.of(
						"null productId",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": null, "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID),
						"items[0].productId"
				),
				Arguments.of(
						"lowercase currency",
						"""
						{ "customerId": "%s", "currency": "eur", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"currency"
				),
				Arguments.of(
						"2-letter currency",
						"""
						{ "customerId": "%s", "currency": "EU", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"currency"
				),
				Arguments.of(
						"4-letter currency",
						"""
						{ "customerId": "%s", "currency": "EURO", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"currency"
				),
				Arguments.of(
						"unknown ISO 4217 currency",
						"""
						{ "customerId": "%s", "currency": "XYZ", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"currency"
				),
				Arguments.of(
						"missing currency",
						"""
						{ "customerId": "%s", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"currency"
				),
				Arguments.of(
						"empty items",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [] }
						""".formatted(CUSTOMER_ID),
						"items"
				),
				Arguments.of(
						"missing items",
						"""
						{ "customerId": "%s", "currency": "EUR" }
						""".formatted(CUSTOMER_ID),
						"items"
				),
				Arguments.of(
						"null item element",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [null] }
						""".formatted(CUSTOMER_ID),
						"items[0]"
				),
				Arguments.of(
						"101 items exceeds max",
						buildRequestWithItemCount(101),
						"items"
				),
				Arguments.of(
						"zero quantity",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 0, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].quantity"
				),
				Arguments.of(
						"negative quantity",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": -1, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].quantity"
				),
				Arguments.of(
						"fractional quantity",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1.5, "unitPrice": 10.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].quantity"
				),
				Arguments.of(
						"zero unitPrice",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 0 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].unitPrice"
				),
				Arguments.of(
						"negative unitPrice",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": -5.00 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].unitPrice"
				),
				Arguments.of(
						"5 decimal places unitPrice",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.12345 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].unitPrice"
				),
				Arguments.of(
						"5 trailing-zero decimal places unitPrice",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 10.00000 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].unitPrice"
				),
				Arguments.of(
						"16 integer digits unitPrice",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 1, "unitPrice": 1000000000000000 }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items[0].unitPrice"
				),
				Arguments.of(
						"computed total overflow",
						"""
						{ "customerId": "%s", "currency": "EUR", "items": [{ "productId": "%s", "quantity": 2, "unitPrice": "999999999999999.9999" }] }
						""".formatted(CUSTOMER_ID, PRODUCT_A),
						"items"
				),
				Arguments.of(
						"duplicate productId",
						"""
						{
						  "customerId": "%s",
						  "currency": "EUR",
						  "items": [
						    { "productId": "%s", "quantity": 1, "unitPrice": 10.00 },
						    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 }
						  ]
						}
						""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_A),
						"items[1].productId"
				)
		);
	}

	@ParameterizedTest
	@ValueSource(strings = { "1E+1000000000", "1E+2147483647" })
	void rejectsHugeExponentJsonNumbersQuicklyWith400ProblemDetail(String hugeJsonNumber) {
		String body = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [{ "productId": "%s", "quantity": 1, "unitPrice": %s }]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, hugeJsonNumber);

		assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
				assertValidationProblem(
						restClient.post()
								.uri(ORDERS_PATH)
								.header(OrderController.IDEMPOTENCY_KEY_HEADER, "idem-exp-" + UUID.randomUUID())
								.contentType(MediaType.APPLICATION_JSON)
								.body(body),
						"items[0].unitPrice"
				));

		assertThat(countOrders()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	@Test
	void rejectsMalformedJsonWith400ProblemDetail() {
		restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, "idem-malformed")
				.contentType(MediaType.APPLICATION_JSON)
				.body("{bad json")
				.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody()
				.jsonPath("$.type").isEqualTo("urn:order-platform:problem:malformed-request")
				.jsonPath("$.status").isEqualTo(400)
				.jsonPath("$.title").isEqualTo("Malformed request")
				.jsonPath("$.instance").isEqualTo(ORDERS_PATH);

		assertThat(countOrders()).isZero();
		assertThat(countOutboxEvents()).isZero();
	}

	@Test
	void validatesRequestBeforeCheckingExistingIdempotencyKey() {
		String reusedKey = "idem-existing-key";

		restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, reusedKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(validSingleItemBody())
				.exchange()
				.expectStatus().isCreated();

		String invalidDuplicateProductBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": 10.00 },
				    { "productId": "%s", "quantity": 1, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_A);

		assertValidationProblem(
				restClient.post()
						.uri(ORDERS_PATH)
						.header(OrderController.IDEMPOTENCY_KEY_HEADER, reusedKey)
						.contentType(MediaType.APPLICATION_JSON)
						.body(invalidDuplicateProductBody),
				"items[1].productId"
		);

		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOutboxEvents()).isEqualTo(1);
	}

	private void assertValidationProblem(RestTestClient.RequestHeadersSpec<?> requestSpec, String expectedField) {
		var result = requestSpec.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode problem = jsonMapper.readTree(result.getResponseBody());
		assertThat(problem.get("type").asString()).isEqualTo("urn:order-platform:problem:validation-error");
		assertThat(problem.get("status").asInt()).isEqualTo(400);
		assertThat(problem.get("title").asString()).isEqualTo("Validation failed");
		assertThat(problem.get("instance").asString()).isEqualTo(ORDERS_PATH);

		JsonNode errors = problem.get("errors");
		assertThat(errors).isNotNull();
		assertThat(errors.isArray()).isTrue();
		assertThat(errors.isEmpty()).isFalse();

		List<String> fields = IntStream.range(0, errors.size())
				.mapToObj(i -> errors.get(i).get("field").asString())
				.toList();
		assertThat(fields).contains(expectedField);
	}

	private static String validSingleItemBody() {
		return """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);
	}

	private static String buildRequestWithItemCount(int count) {
		String items = IntStream.range(0, count)
				.mapToObj(_ -> """
						{ "productId": "%s", "quantity": 1, "unitPrice": "1.00" }
						""".formatted(UUID.randomUUID()))
				.collect(Collectors.joining(","));
		return """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [%s]
				}
				""".formatted(CUSTOMER_ID, items);
	}

}
