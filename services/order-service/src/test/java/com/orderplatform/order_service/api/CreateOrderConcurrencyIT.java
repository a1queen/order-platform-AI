package com.orderplatform.order_service.api;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.RepeatedTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class CreateOrderConcurrencyIT extends AbstractOrderApiIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";
	private static final String PRODUCT_B = "33333333-3333-3333-3333-333333333333";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@RepeatedTest(5)
	void concurrentIdenticalRequestsProduceExactlyOne201AndNine200WithSameOrderAndZero5xx() throws Exception {
		int threadCount = 10;
		String sharedKey = "idem-concurrent-same-" + UUID.randomUUID();

		String payloadVariantOne = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 },
				    { "productId": "%s", "quantity": 1, "unitPrice": "5.50" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_B);

		String payloadVariantTwoCanonicallyIdentical = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": 5.5 },
				    { "productId": "%s", "quantity": 2, "unitPrice": "10.0000" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_B, PRODUCT_A);

		List<String> payloads = new ArrayList<>(threadCount);
		for (int i = 0; i < threadCount; i++) {
			payloads.add((i % 2 == 0) ? payloadVariantOne : payloadVariantTwoCanonicallyIdentical);
		}

		List<CapturedResponse> responses = executeConcurrently(sharedKey, payloads);

		assertThat(responses)
				.noneMatch(r -> r.status() >= 500);

		List<CapturedResponse> createdResponses = responses.stream()
				.filter(r -> r.status() == 201)
				.toList();
		List<CapturedResponse> replayedResponses = responses.stream()
				.filter(r -> r.status() == 200)
				.toList();

		assertThat(createdResponses).hasSize(1);
		assertThat(replayedResponses).hasSize(threadCount - 1);

		CapturedResponse winner = createdResponses.getFirst();
		JsonNode winnerBody = jsonMapper.readTree(winner.body());
		String winningOrderId = winnerBody.get("id").asString();
		assertThat(winner.locationHeader()).isEqualTo("/api/v1/orders/" + winningOrderId);

		for (CapturedResponse replay : replayedResponses) {
			assertThat(replay.locationHeader()).isNull();
			JsonNode replayBody = jsonMapper.readTree(replay.body());
			assertThat(replayBody).isEqualTo(winnerBody);
		}

		assertThat(countOrders()).isEqualTo(1);
		assertThat(countOrderItems()).isEqualTo(2);
		assertThat(countOutboxEvents()).isEqualTo(1);
		UUID outboxAggregateId = jdbcClient.sql("SELECT aggregate_id FROM outbox_events")
				.query(UUID.class)
				.single();
		assertThat(outboxAggregateId).isEqualTo(UUID.fromString(winningOrderId));
	}

	@RepeatedTest(5)
	void concurrentConflictingRequestsWithSameKeyProduceExactlyOne201And200Or409ForAllOthers() throws Exception {
		int threadCount = 10;
		String sharedKey = "idem-concurrent-mixed-" + UUID.randomUUID();

		String payloadA = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);

		String payloadB = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": 15.00 },
				    { "productId": "%s", "quantity": 3, "unitPrice": 5.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_B);

		List<String> payloads = new ArrayList<>(threadCount);
		for (int i = 0; i < threadCount; i++) {
			payloads.add((i < threadCount / 2) ? payloadA : payloadB);
		}

		List<CapturedResponse> responses = executeConcurrently(sharedKey, payloads);

		assertThat(responses)
				.noneMatch(r -> r.status() >= 500);

		List<CapturedResponse> createdResponses = responses.stream()
				.filter(r -> r.status() == 201)
				.toList();
		assertThat(createdResponses).hasSize(1);

		CapturedResponse winner = createdResponses.getFirst();
		JsonNode winnerBody = jsonMapper.readTree(winner.body());
		UUID winningOrderId = UUID.fromString(winnerBody.get("id").asString());
		String winningPayload = winner.sentPayload();

		int expectedReplays = 0;
		int expectedConflicts = 0;
		int actualReplays = 0;
		int actualConflicts = 0;

		for (CapturedResponse response : responses) {
			if (response == winner) {
				continue;
			}

			if (response.sentPayload().equals(winningPayload)) {
				expectedReplays++;
				assertThat(response.status()).isEqualTo(200);
				assertThat(response.locationHeader()).isNull();
				assertThat(jsonMapper.readTree(response.body())).isEqualTo(winnerBody);
				actualReplays++;
			}
			else {
				expectedConflicts++;
				assertThat(response.status()).isEqualTo(409);
				JsonNode problem = jsonMapper.readTree(response.body());
				assertThat(problem.get("type").asString())
						.isEqualTo("urn:order-platform:problem:idempotency-key-conflict");
				assertThat(problem.get("status").asInt()).isEqualTo(409);
				assertThat(problem.get("instance").asString()).isEqualTo(ORDERS_PATH);
				actualConflicts++;
			}
		}

		assertThat(actualReplays).isEqualTo(expectedReplays).isEqualTo((threadCount / 2) - 1);
		assertThat(actualConflicts).isEqualTo(expectedConflicts).isEqualTo(threadCount / 2);

		assertThat(countOrders()).isEqualTo(1);
		int expectedItemCount = winningPayload.equals(payloadA) ? 1 : 2;
		BigDecimal expectedTotal = winningPayload.equals(payloadA)
				? new BigDecimal("20.0000")
				: new BigDecimal("30.0000");

		assertThat(countOrderItems()).isEqualTo(expectedItemCount);
		assertThat(countOutboxEvents()).isEqualTo(1);
		BigDecimal persistedTotal = jdbcClient.sql("SELECT total_amount FROM orders WHERE id = ?")
				.param(winningOrderId)
				.query(BigDecimal.class)
				.single();
		UUID outboxAggregateId = jdbcClient.sql("SELECT aggregate_id FROM outbox_events")
				.query(UUID.class)
				.single();
		assertThat(persistedTotal).isEqualTo(expectedTotal);
		assertThat(outboxAggregateId).isEqualTo(winningOrderId);
	}

	private List<CapturedResponse> executeConcurrently(String idempotencyKey, List<String> payloads) throws Exception {
		int threadCount = payloads.size();
		CountDownLatch ready = new CountDownLatch(threadCount);
		CountDownLatch startGate = new CountDownLatch(1);

		try (ExecutorService executor = Executors.newFixedThreadPool(threadCount)) {
			List<Future<CapturedResponse>> futures = new ArrayList<>(threadCount);
			for (String payload : payloads) {
				futures.add(executor.submit(() -> {
					ready.countDown();
					startGate.await();

					var result = restClient.post()
							.uri(ORDERS_PATH)
							.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
							.contentType(MediaType.APPLICATION_JSON)
							.body(payload)
							.exchange()
							.expectBody(String.class)
							.returnResult();

					return new CapturedResponse(
							payload,
							result.getStatus().value(),
							result.getResponseHeaders().getFirst(HttpHeaders.LOCATION),
							result.getResponseBody()
					);
				}));
			}

			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			startGate.countDown();

			List<CapturedResponse> results = new ArrayList<>(threadCount);
			for (Future<CapturedResponse> future : futures) {
				results.add(future.get(30, TimeUnit.SECONDS));
			}
			return results;
		}
	}

	private record CapturedResponse(
			String sentPayload,
			int status,
			String locationHeader,
			String body
	) {
	}

}
