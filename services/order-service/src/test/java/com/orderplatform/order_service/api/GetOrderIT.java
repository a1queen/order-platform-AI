package com.orderplatform.order_service.api;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class GetOrderIT extends AbstractOrderApiIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";
	private static final String PRODUCT_B = "33333333-3333-3333-3333-333333333333";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Test
	void retrievesCreatedOrderByIdWithExactSameJsonRepresentationAndPreservedItemOrder() {
		String requestBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 3, "unitPrice": 10.5 },
				    { "productId": "%s", "quantity": 2, "unitPrice": "7.1666" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_B, PRODUCT_A);

		var createResult = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, "idem-get-order-1")
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.exchange()
				.expectStatus().isCreated()
				.expectHeader().exists(HttpHeaders.LOCATION)
				.expectBody(String.class)
				.returnResult();

		String location = createResult.getResponseHeaders().getFirst(HttpHeaders.LOCATION);
		JsonNode createdJson = jsonMapper.readTree(createResult.getResponseBody());
		String orderId = createdJson.get("id").asString();
		assertThat(location).isEqualTo(ORDERS_PATH + "/" + orderId);

		var getResult = restClient.get()
				.uri(location)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().doesNotExist(HttpHeaders.LOCATION)
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode fetchedJson = jsonMapper.readTree(getResult.getResponseBody());
		assertThat(fetchedJson).isEqualTo(createdJson);
		assertThat(fetchedJson.get("id").asString()).isEqualTo(orderId);
		assertThat(fetchedJson.get("customerId").asString()).isEqualTo(CUSTOMER_ID);
		assertThat(fetchedJson.get("currency").asString()).isEqualTo("EUR");
		assertThat(fetchedJson.get("status").asString()).isEqualTo("CREATED");
		assertThat(fetchedJson.get("totalAmount").isString()).isTrue();
		assertThat(fetchedJson.get("totalAmount").asString()).isEqualTo("45.8332");
		assertThat(Instant.parse(fetchedJson.get("createdAt").asString())).isNotNull();
		assertThat(fetchedJson.get("items").size()).isEqualTo(2);
		assertThat(fetchedJson.get("items").get(0).get("productId").asString()).isEqualTo(PRODUCT_B);
		assertThat(fetchedJson.get("items").get(0).get("quantity").asInt()).isEqualTo(3);
		assertThat(fetchedJson.get("items").get(0).get("unitPrice").isString()).isTrue();
		assertThat(fetchedJson.get("items").get(0).get("unitPrice").asString()).isEqualTo("10.5000");
		assertThat(fetchedJson.get("items").get(1).get("productId").asString()).isEqualTo(PRODUCT_A);
		assertThat(fetchedJson.get("items").get(1).get("quantity").asInt()).isEqualTo(2);
		assertThat(fetchedJson.get("items").get(1).get("unitPrice").isString()).isTrue();
		assertThat(fetchedJson.get("items").get(1).get("unitPrice").asString()).isEqualTo("7.1666");
	}

	@Test
	void returns404ProblemDetailWhenOrderDoesNotExist() {
		UUID unknownOrderId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
		String path = ORDERS_PATH + "/" + unknownOrderId;

		restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isEqualTo(HttpStatus.NOT_FOUND)
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody()
				.jsonPath("$.type").isEqualTo("urn:order-platform:problem:order-not-found")
				.jsonPath("$.title").isEqualTo("Order not found")
				.jsonPath("$.status").isEqualTo(404)
				.jsonPath("$.detail").isEqualTo("Order with id '" + unknownOrderId + "' was not found.")
				.jsonPath("$.instance").isEqualTo(path);
	}

	@Test
	void returns400ValidationProblemDetailWhenOrderIdIsMalformedUuid() {
		String path = ORDERS_PATH + "/not-a-uuid";

		restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody()
				.jsonPath("$.type").isEqualTo("urn:order-platform:problem:validation-error")
				.jsonPath("$.title").isEqualTo("Validation failed")
				.jsonPath("$.status").isEqualTo(400)
				.jsonPath("$.instance").isEqualTo(path)
				.jsonPath("$.errors.length()").isEqualTo(1)
				.jsonPath("$.errors[0].field").isEqualTo("id")
				.jsonPath("$.errors[0].message").isEqualTo("invalid value format");
	}

}
