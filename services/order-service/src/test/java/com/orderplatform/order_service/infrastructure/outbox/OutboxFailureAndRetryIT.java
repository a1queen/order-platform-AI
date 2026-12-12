package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.api.OrderController;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.client.RestTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import({TestcontainersConfiguration.class, OutboxFailureAndRetryIT.TestConfig.class})
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OutboxFailureAndRetryIT {

	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@LocalServerPort
	private int port;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private OutboxPoller outboxPoller;

	@Autowired
	private FailingOutboxEventSender testSender;

	@Autowired
	private MutableClock testClock;

	@Autowired
	private OutboxProperties outboxProperties;

	private RestTestClient restClient;

	@BeforeEach
	void setUp() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
		testSender.reset();
		testClock.setInstant(Instant.parse("2026-06-01T12:00:00.000000Z"));
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	@Test
	void orderCreationReturns201EvenWhenEventSenderFails() {
		testSender.failWith(new IllegalStateException("Kafka broker cluster unavailable"));

		String idempotencyKey = "idem-fail-" + UUID.randomUUID();
		UUID orderId = postOrder(idempotencyKey);

		// Order is successfully stored in CREATED status
		Map<String, Object> orderRow = jdbcClient.sql("SELECT status FROM orders WHERE id = ?")
				.param(orderId)
				.query()
				.singleRow();
		assertThat(orderRow.get("status")).isEqualTo("CREATED");

		// Outbox event is safely enqueued as PENDING with retry_count = 0
		Map<String, Object> outboxRow = jdbcClient.sql("""
				SELECT status, retry_count, published_at, last_error
				FROM outbox_events
				WHERE aggregate_id = ?
				""")
				.param(orderId)
				.query()
				.singleRow();
		assertThat(outboxRow.get("status")).isEqualTo("PENDING");
		assertThat(outboxRow.get("retry_count")).isEqualTo(0);
		assertThat(outboxRow.get("published_at")).isNull();
		assertThat(outboxRow.get("last_error")).isNull();

		// Poller attempt fails, updates retry_count and last_error while keeping status PENDING
		OutboxPoller.PollResult pollResult = outboxPoller.pollOnce();
		assertThat(pollResult).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));

		Map<String, Object> retriedRow = jdbcClient.sql("""
				SELECT status, retry_count, published_at, last_error
				FROM outbox_events
				WHERE aggregate_id = ?
				""")
				.param(orderId)
				.query()
				.singleRow();
		assertThat(retriedRow.get("status")).isEqualTo("PENDING");
		assertThat(retriedRow.get("retry_count")).isEqualTo(1);
		assertThat(retriedRow.get("published_at")).isNull();
		assertThat(retriedRow.get("last_error"))
				.isEqualTo("java.lang.IllegalStateException: Kafka broker cluster unavailable");
	}

	@Test
	void backoffProgressionAndRecoveryOnSubsequentAttempt() {
		Instant t0 = Instant.parse("2026-06-01T12:00:00.000000Z");
		testClock.setInstant(t0);
		testSender.failWith(new RuntimeException("Transient Kafka transport error"));

		String idempotencyKey = "idem-backoff-" + UUID.randomUUID();
		UUID orderId = postOrder(idempotencyKey);

		UUID eventId = jdbcClient.sql("SELECT id FROM outbox_events WHERE aggregate_id = ?")
				.param(orderId)
				.query(UUID.class)
				.single();

		// Attempt 1 at t0 -> initial delay 1s -> next_attempt_at = t0 + 1s
		OutboxPoller.PollResult poll1 = outboxPoller.pollOnce();
		assertThat(poll1).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));

		Instant nextAttempt1 = queryNextAttemptAt(eventId);
		assertThat(nextAttempt1).isEqualTo(t0.plusSeconds(1));
		assertThat(queryRetryCount(eventId)).isEqualTo(1);

		// Polling before next_attempt_at (t0 + 500ms) does not claim the event
		testClock.setInstant(t0.plusMillis(500));
		OutboxPoller.PollResult prematurePoll = outboxPoller.pollOnce();
		assertThat(prematurePoll).isEqualTo(OutboxPoller.PollResult.EMPTY);

		// Attempt 2 at nextAttempt1 (t0 + 1s) -> delay 2s (1s * 2.0^1) -> next_attempt_at = t1 + 2s
		testClock.setInstant(nextAttempt1);
		OutboxPoller.PollResult poll2 = outboxPoller.pollOnce();
		assertThat(poll2).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));

		Instant nextAttempt2 = queryNextAttemptAt(eventId);
		assertThat(nextAttempt2).isEqualTo(nextAttempt1.plusSeconds(2));
		assertThat(queryRetryCount(eventId)).isEqualTo(2);

		// Attempt 3 at nextAttempt2 (t0 + 3s) -> delay 4s (1s * 2.0^2) -> next_attempt_at = t2 + 4s
		testClock.setInstant(nextAttempt2);
		OutboxPoller.PollResult poll3 = outboxPoller.pollOnce();
		assertThat(poll3).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));

		Instant nextAttempt3 = queryNextAttemptAt(eventId);
		assertThat(nextAttempt3).isEqualTo(nextAttempt2.plusSeconds(4));
		assertThat(queryRetryCount(eventId)).isEqualTo(3);

		// Sender recovers before next attempt
		testSender.succeed();

		// Advance clock to nextAttempt3 (t0 + 7s) and poll
		testClock.setInstant(nextAttempt3);
		OutboxPoller.PollResult recoveryPoll = outboxPoller.pollOnce();
		assertThat(recoveryPoll).isEqualTo(new OutboxPoller.PollResult(1, 1, 0, 0, 0));

		Map<String, Object> publishedRow = jdbcClient.sql("""
				SELECT status, retry_count, published_at, last_error
				FROM outbox_events
				WHERE id = ?
				""")
				.param(eventId)
				.query()
				.singleRow();
		assertThat(publishedRow.get("status")).isEqualTo("PUBLISHED");
		assertThat(publishedRow.get("retry_count")).isEqualTo(3);
		assertThat(publishedRow.get("published_at")).isNotNull();
		assertThat(publishedRow.get("last_error")).isNull();
		assertThat(testSender.sentMessages()).hasSize(1);
		assertThat(testSender.sentMessages().getFirst().eventId()).isEqualTo(eventId);

		// Subsequent poll is a no-op
		assertThat(outboxPoller.pollOnce()).isEqualTo(OutboxPoller.PollResult.EMPTY);
	}

	@Test
	void formatsAndTruncatesLastErrorToAtMost1024CharsWithoutStackTrace() {
		Instant t0 = Instant.parse("2026-06-01T15:00:00.000000Z");
		testClock.setInstant(t0);

		String longDetail = "A".repeat(2000);
		testSender.failWith(new RuntimeException(longDetail));

		String idempotencyKey = "idem-trunc-" + UUID.randomUUID();
		UUID orderId = postOrder(idempotencyKey);

		OutboxPoller.PollResult result = outboxPoller.pollOnce();
		assertThat(result).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));

		String lastError = jdbcClient.sql("SELECT last_error FROM outbox_events WHERE aggregate_id = ?")
				.param(orderId)
				.query(String.class)
				.single();

		assertThat(lastError).hasSize(OutboxRetryPolicy.MAX_ERROR_LENGTH);
		assertThat(lastError).endsWith("...");
		assertThat(lastError).startsWith("java.lang.RuntimeException: AAAAA");
		assertThat(lastError).doesNotContain("\tat ");
		assertThat(lastError).doesNotContain("\n");
		assertThat(lastError).doesNotContain("\r");
	}

	@Test
	void transitionsToTerminalFailedWhenMaxRetriesExceededAndIsNeverRepolled() {
		Instant current = Instant.parse("2026-06-01T18:00:00.000000Z");
		testClock.setInstant(current);
		testSender.failWith(new IllegalStateException("Permanent broker rejection"));

		String idempotencyKey = "idem-terminal-" + UUID.randomUUID();
		UUID orderId = postOrder(idempotencyKey);

		UUID eventId = jdbcClient.sql("SELECT id FROM outbox_events WHERE aggregate_id = ?")
				.param(orderId)
				.query(UUID.class)
				.single();

		int maxRetries = outboxProperties.maxRetries();
		assertThat(maxRetries).isEqualTo(5);

		// Fail retries 1 through 5 (status remains PENDING)
		for (int attempt = 1; attempt <= maxRetries; attempt++) {
			OutboxPoller.PollResult poll = outboxPoller.pollOnce();
			assertThat(poll).isEqualTo(new OutboxPoller.PollResult(1, 0, 1, 0, 0));
			assertThat(queryRetryCount(eventId)).isEqualTo(attempt);
			assertThat(queryStatus(eventId)).isEqualTo("PENDING");

			current = queryNextAttemptAt(eventId);
			testClock.setInstant(current);
		}

		// Attempt 6: newRetryCount (6) > maxRetries (5) -> terminal FAILED
		OutboxPoller.PollResult terminalPoll = outboxPoller.pollOnce();
		assertThat(terminalPoll).isEqualTo(new OutboxPoller.PollResult(1, 0, 0, 1, 0));

		Map<String, Object> failedRow = jdbcClient.sql("""
				SELECT status, retry_count, published_at, last_error
				FROM outbox_events
				WHERE id = ?
				""")
				.param(eventId)
				.query()
				.singleRow();
		assertThat(failedRow.get("status")).isEqualTo("FAILED");
		assertThat(failedRow.get("retry_count")).isEqualTo(6);
		assertThat(failedRow.get("published_at")).isNull();
		assertThat(failedRow.get("last_error"))
				.isEqualTo("java.lang.IllegalStateException: Permanent broker rejection");

		// Future polls even with clock advanced far in future never claim the FAILED event
		testClock.advance(Duration.ofDays(30));
		assertThat(outboxPoller.pollOnce()).isEqualTo(OutboxPoller.PollResult.EMPTY);
		assertThat(queryStatus(eventId)).isEqualTo("FAILED");
	}

	private UUID postOrder(String idempotencyKey) {
		String requestBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": "10.0000" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);

		var response = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.exchange()
				.expectStatus().isCreated()
				.expectBody(String.class)
				.returnResult();

		JsonNode json = jsonMapper.readTree(response.getResponseBody());
		return UUID.fromString(json.get("id").asString());
	}

	private Instant queryNextAttemptAt(UUID eventId) {
		return jdbcClient.sql("SELECT next_attempt_at FROM outbox_events WHERE id = ?")
				.param(eventId)
				.query(Instant.class)
				.single();
	}

	private int queryRetryCount(UUID eventId) {
		return jdbcClient.sql("SELECT retry_count FROM outbox_events WHERE id = ?")
				.param(eventId)
				.query(Integer.class)
				.single();
	}

	private String queryStatus(UUID eventId) {
		return jdbcClient.sql("SELECT status FROM outbox_events WHERE id = ?")
				.param(eventId)
				.query(String.class)
				.single();
	}

	@TestConfiguration(proxyBeanMethods = false)
	static class TestConfig {

		@Bean
		@Primary
		MutableClock mutableClock() {
			return new MutableClock(Instant.parse("2026-06-01T12:00:00.000000Z"), ZoneOffset.UTC);
		}

		@Bean
		@Primary
		FailingOutboxEventSender failingOutboxEventSender() {
			return new FailingOutboxEventSender();
		}

	}

	static final class FailingOutboxEventSender implements OutboxEventSender {

		private volatile RuntimeException failure;
		private final List<OutboxMessage> sentMessages = new CopyOnWriteArrayList<>();

		void failWith(RuntimeException failure) {
			this.failure = failure;
		}

		void succeed() {
			this.failure = null;
		}

		void reset() {
			this.failure = null;
			this.sentMessages.clear();
		}

		@Override
		public void send(OutboxMessage message) {
			RuntimeException ex = this.failure;
			if (ex != null) {
				throw ex;
			}
			sentMessages.add(message);
		}

		List<OutboxMessage> sentMessages() {
			return List.copyOf(sentMessages);
		}

	}

	static final class MutableClock extends Clock {

		private volatile Instant currentInstant;
		private final ZoneId zone;

		MutableClock(Instant initialInstant, ZoneId zone) {
			this.currentInstant = Objects.requireNonNull(initialInstant, "initialInstant must not be null");
			this.zone = Objects.requireNonNull(zone, "zone must not be null");
		}

		@Override
		public ZoneId getZone() {
			return zone;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return new MutableClock(currentInstant, zone);
		}

		@Override
		public Instant instant() {
			return currentInstant;
		}

		void setInstant(Instant instant) {
			this.currentInstant = Objects.requireNonNull(instant, "instant must not be null");
		}

		void advance(Duration duration) {
			this.currentInstant = this.currentInstant.plus(duration);
		}

	}

}
