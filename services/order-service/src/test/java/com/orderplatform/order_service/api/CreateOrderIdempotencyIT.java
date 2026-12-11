package com.orderplatform.order_service.api;

import java.math.BigDecimal;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class CreateOrderIdempotencyIT extends AbstractOrderApiIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String OTHER_CUSTOMER_ID = "99999999-9999-9999-9999-999999999999";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";
	private static final String PRODUCT_B = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Test
	void replaysExactSameRequestWith200SameBodyNoLocationHeaderAndSinglePersistedRow() {
		String idempotencyKey = "idem-replay-exact";
		String body = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 3, "unitPrice": 10.50 },
				    { "productId": "%s", "quantity": 2, "unitPrice": "10.00" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_B, PRODUCT_A);

		var firstResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(body)
				.exchange()
				.expectStatus().isCreated()
				.expectHeader().exists(HttpHeaders.LOCATION)
				.expectBody(String.class)
				.returnResult();

		var replayResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(body)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().doesNotExist(HttpHeaders.LOCATION)
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode firstJson = jsonMapper.readTree(firstResult.getResponseBody());
		JsonNode replayJson = jsonMapper.readTree(replayResult.getResponseBody());

		assertThat(replayJson).isEqualTo(firstJson);
		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(2);
		assertThat(countOutboxEvents()).isEqualTo(1);
	}

	@Test
	void replaysCanonicallyEquivalentRequestWithReorderedItemsAndDifferentDecimalTrailingZeros() {
		String idempotencyKey = "idem-replay-canonical";
		String initialBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 3, "unitPrice": "10.50" },
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_B, PRODUCT_A);

		String canonicallyIdenticalBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.0 },
				    { "productId": "%s", "quantity": 3, "unitPrice": "10.5000" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_B);

		var firstResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(initialBody)
				.exchange()
				.expectStatus().isCreated()
				.expectBody(String.class)
				.returnResult();

		var replayResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(canonicallyIdenticalBody)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().doesNotExist(HttpHeaders.LOCATION)
				.expectBody(String.class)
				.returnResult();

		JsonNode firstJson = jsonMapper.readTree(firstResult.getResponseBody());
		JsonNode replayJson = jsonMapper.readTree(replayResult.getResponseBody());

		assertThat(replayJson).isEqualTo(firstJson);
		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(2);
		assertThat(countOutboxEvents()).isEqualTo(1);
	}

	@Test
	void returns409ProblemDetailWhenSameKeyIsReusedWithDifferentPayloadAndLeavesOriginalOrderUnchanged() {
		String idempotencyKey = "idem-conflict-key";
		String initialBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);

		String differentQuantityBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 5, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);

		String differentCustomerBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(OTHER_CUSTOMER_ID, PRODUCT_A);

		var createdResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(initialBody)
				.exchange()
				.expectStatus().isCreated()
				.expectBody(String.class)
				.returnResult();

		UUID createdOrderId = UUID.fromString(jsonMapper.readTree(createdResult.getResponseBody()).get("id").asString());

		for (String conflictingBody : new String[] { differentQuantityBody, differentCustomerBody }) {
			restClient.post()
					.uri(ORDERS_PATH)
					.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
					.contentType(MediaType.APPLICATION_JSON)
					.body(conflictingBody)
					.exchange()
					.expectStatus().isEqualTo(HttpStatus.CONFLICT)
					.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
					.expectBody()
					.jsonPath("$.type").isEqualTo("urn:order-platform:problem:idempotency-key-conflict")
					.jsonPath("$.title").isEqualTo("Idempotency key conflict")
					.jsonPath("$.status").isEqualTo(409)
					.jsonPath("$.instance").isEqualTo(ORDERS_PATH);
		}

		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(1);
		assertThat(countOutboxEvents()).isEqualTo(1);

		BigDecimal storedTotal = jdbcClient.sql("SELECT total_amount FROM orders WHERE id = ?")
				.param(createdOrderId)
				.query(BigDecimal.class)
				.single();
		Integer storedQuantity = jdbcClient.sql("SELECT quantity FROM order_items WHERE order_id = ?")
				.param(createdOrderId)
				.query(Integer.class)
				.single();
		UUID outboxAggregateId = jdbcClient.sql("SELECT aggregate_id FROM outbox_events")
				.query(UUID.class)
				.single();
		assertThat(storedTotal).isEqualTo(new BigDecimal("20.0000"));
		assertThat(storedQuantity).isEqualTo(2);
		assertThat(outboxAggregateId).isEqualTo(createdOrderId);
	}

}
