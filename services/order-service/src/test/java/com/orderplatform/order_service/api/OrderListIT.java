package com.orderplatform.order_service.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class OrderListIT extends AbstractOrderApiIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final UUID CUSTOMER_A = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID CUSTOMER_B = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final Instant TIED_CREATED_AT = Instant.parse("2026-06-01T12:34:56.123456Z");

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Test
	void traversesTimestampTiesWithoutDuplicatesAndPreservesItemOrder() throws Exception {
		List<UUID> seededIds = List.of(new UUID(0, 1), new UUID(0, 2), new UUID(0, 3), new UUID(0, 4), new UUID(0, 5));
		for (UUID id : seededIds) {
			insertOrder(id, CUSTOMER_A, OrderStatus.CREATED, TIED_CREATED_AT, List.of(
					new ItemFixture(PRODUCT_B, 2, new BigDecimal("1.2500")),
					new ItemFixture(PRODUCT_A, 2, new BigDecimal("0.2500"))
			));
		}

		List<String> actualIds = new ArrayList<>();
		String path = ORDERS_PATH + "?limit=2";
		for (int pageNumber = 0; pageNumber < 3; pageNumber++) {
			JsonNode page = getPage(path);
			JsonNode orders = page.get("orders");
			assertThat(orders.size()).isEqualTo(pageNumber < 2 ? 2 : 1);
			for (JsonNode order : orders) {
				actualIds.add(order.get("id").asString());
			}

			if (pageNumber == 0) {
				JsonNode firstOrder = orders.get(0);
				assertThat(firstOrder.get("customerId").asString()).isEqualTo(CUSTOMER_A.toString());
				assertThat(firstOrder.get("items").get(0).get("productId").asString()).isEqualTo(PRODUCT_B.toString());
				assertThat(firstOrder.get("items").get(1).get("productId").asString()).isEqualTo(PRODUCT_A.toString());
			}

			boolean expectedHasMore = pageNumber < 2;
			assertThat(page.get("hasMore").asBoolean()).isEqualTo(expectedHasMore);
			JsonNode nextCursor = page.get("nextCursor");
			if (expectedHasMore) {
				assertThat(nextCursor.isTextual()).isTrue();
				path = ORDERS_PATH + "?limit=2&cursor=" + nextCursor.asString();
			}
			else {
				assertThat(nextCursor.isNull()).isTrue();
			}
		}

		List<String> expectedIds = seededIds.stream()
				.sorted(Comparator.reverseOrder())
				.map(UUID::toString)
				.toList();
		assertThat(actualIds).containsExactlyElementsOf(expectedIds);
	}

	@Test
	void filtersByCustomerStatusAndTheirCombinationAndReturnsEmptyPages() throws Exception {
		UUID orderA = new UUID(0, 11);
		UUID orderB = new UUID(0, 12);
		UUID orderC = new UUID(0, 13);
		UUID orderD = new UUID(0, 14);
		insertOrder(orderA, CUSTOMER_A, OrderStatus.CREATED, TIED_CREATED_AT, standardItems());
		insertOrder(orderB, CUSTOMER_A, OrderStatus.PAID, TIED_CREATED_AT.plusSeconds(1), standardItems());
		insertOrder(orderC, CUSTOMER_B, OrderStatus.PAID, TIED_CREATED_AT.plusSeconds(2), standardItems());
		insertOrder(orderD, CUSTOMER_A, OrderStatus.PAYMENT_FAILED, TIED_CREATED_AT.plusSeconds(3), standardItems());

		assertThat(orderIds(getPage(ORDERS_PATH + "?customerId=" + CUSTOMER_A)))
				.containsExactly(orderD.toString(), orderB.toString(), orderA.toString());
		assertThat(orderIds(getPage(ORDERS_PATH + "?status=PAID")))
				.containsExactly(orderC.toString(), orderB.toString());
		assertThat(orderIds(getPage(ORDERS_PATH + "?customerId=" + CUSTOMER_A + "&status=PAID")))
				.containsExactly(orderB.toString());

		JsonNode emptyPage = getPage(ORDERS_PATH + "?customerId=bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
		assertThat(emptyPage.get("orders").isEmpty()).isTrue();
		assertThat(emptyPage.get("hasMore").asBoolean()).isFalse();
		assertThat(emptyPage.get("nextCursor").isNull()).isTrue();
	}

	@ParameterizedTest
	@ValueSource(strings = {"0", "101", "abc"})
	void rejectsInvalidLimitAsValidationProblem(String limit) {
		assertValidationProblem(ORDERS_PATH + "?limit=" + limit, "limit");
	}

	@ParameterizedTest
	@ValueSource(strings = {"", "%20%20", "not-a-cursor", "AA=="})
	void rejectsBlankMalformedAndNonCanonicalCursors(String cursor) {
		assertValidationProblem(ORDERS_PATH + "?cursor=" + cursor, "cursor");
	}

	@Test
	void rejectsOversizedCursorWithoutEchoingItsValue() {
		String cursor = "a".repeat(129);
		String responseBody = assertValidationProblem(ORDERS_PATH + "?cursor=" + cursor, "cursor");
		assertThat(responseBody).doesNotContain(cursor);
	}

	@Test
	void rejectsMalformedCustomerUuidAndUnknownStatusAsValidationProblems() {
		assertValidationProblem(ORDERS_PATH + "?customerId=not-a-uuid", "customerId");
		assertValidationProblem(ORDERS_PATH + "?status=UNKNOWN", "status");
	}

	private JsonNode getPage(String path) throws Exception {
		String responseBody = restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult()
				.getResponseBody();
		return jsonMapper.readTree(responseBody);
	}

	private String assertValidationProblem(String path, String field) {
		String body = restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody(String.class)
				.returnResult()
				.getResponseBody();
		assertThat(body).contains("\"type\":\"urn:order-platform:problem:validation-error\"");
		assertThat(body).contains("\"status\":400");
		assertThat(body).contains("\"field\":\"" + field + "\"");
		return body;
	}

	private List<String> orderIds(JsonNode page) {
		List<String> ids = new ArrayList<>();
		for (JsonNode order : page.get("orders")) {
			ids.add(order.get("id").asString());
		}
		return ids;
	}

	private void insertOrder(UUID id, UUID customerId, OrderStatus status, Instant createdAt, List<ItemFixture> items) {
		Instant timestamp = createdAt.truncatedTo(ChronoUnit.MICROS);
		jdbcClient.sql("""
				INSERT INTO orders (
					id, customer_id, currency, status, total_amount, idempotency_key, request_hash, created_at, updated_at
				) VALUES (
					:id, :customerId, 'EUR', :status, 3.0000, :idempotencyKey, :requestHash, :createdAt, :createdAt
				)
				""")
				.param("id", id)
				.param("customerId", customerId)
				.param("status", status.name())
				.param("idempotencyKey", "order-list-it-" + id)
				.param("requestHash", "a".repeat(64))
				.param("createdAt", OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC))
				.update();
		for (int lineNumber = 0; lineNumber < items.size(); lineNumber++) {
			ItemFixture item = items.get(lineNumber);
			jdbcClient.sql("""
					INSERT INTO order_items (order_id, line_number, product_id, quantity, unit_price)
					VALUES (:orderId, :lineNumber, :productId, :quantity, :unitPrice)
					""")
					.param("orderId", id)
					.param("lineNumber", lineNumber)
					.param("productId", item.productId())
					.param("quantity", item.quantity())
					.param("unitPrice", item.unitPrice())
					.update();
		}
	}

	private static List<ItemFixture> standardItems() {
		return List.of(
				new ItemFixture(PRODUCT_B, 2, new BigDecimal("1.2500")),
				new ItemFixture(PRODUCT_A, 2, new BigDecimal("0.2500"))
		);
	}

	private record ItemFixture(UUID productId, int quantity, BigDecimal unitPrice) {
	}

}