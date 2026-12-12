package com.orderplatform.order_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.api.OrderController;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
		"order.outbox.batch-size=10",
		"order.outbox.topic=order.events.concurrent"
})
class OutboxConcurrentPollerIT {

	private static final String TOPIC = "order.events.concurrent";
	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@LocalServerPort
	private int port;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private OutboxStore outboxStore;

	@Autowired
	private OutboxEventSender kafkaSender;

	@Autowired
	private OutboxRetryPolicy retryPolicy;

	@Autowired
	private OutboxProperties properties;

	@Autowired
	private KafkaContainer kafkaContainer;

	private RestTestClient restClient;
	private ExecutorService executor;

	@BeforeEach
	void setUp() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
		executor = Executors.newSingleThreadExecutor();
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	@AfterEach
	void tearDown() throws InterruptedException {
		if (executor != null) {
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	@Test
	void processesTwoBatchesConcurrentlyWithoutDuplicateKafkaDeliveriesOrSkippedEvents() throws Exception {
		int batchSize = properties.batchSize();
		assertThat(batchSize).isEqualTo(10);
		int totalRows = batchSize * 2;

		// 1. Insert 2x batch size rows via REST endpoint
		List<UUID> expectedOrderIds = new ArrayList<>();
		for (int i = 0; i < totalRows; i++) {
			String idempotencyKey = "idem-concurrent-" + i + "-" + UUID.randomUUID();
			expectedOrderIds.add(postOrder(idempotencyKey));
		}

		int pendingCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'")
				.query(Integer.class)
				.single();
		assertThat(pendingCount).isEqualTo(totalRows);

		List<UUID> expectedEventIds = jdbcClient.sql("SELECT id FROM outbox_events ORDER BY created_at ASC, id ASC")
				.query(UUID.class)
				.list();
		assertThat(expectedEventIds).hasSize(totalRows);

		// 2. Set up Poller A with a sender that pauses mid-batch (after 3 events of its 10-event batch)
		CountDownLatch pollerAPaused = new CountDownLatch(1);
		CountDownLatch resumePollerA = new CountDownLatch(1);
		AtomicInteger pollerASendCount = new AtomicInteger(0);

		OutboxEventSender pausingSenderA = message -> {
			kafkaSender.send(message);
			int count = pollerASendCount.incrementAndGet();
			if (count == 3) {
				pollerAPaused.countDown();
				try {
					if (!resumePollerA.await(15, TimeUnit.SECONDS)) {
						throw new IllegalStateException("Timed out waiting for Poller A resume latch");
					}
				}
				catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new RuntimeException("Poller A interrupted during pause", e);
				}
			}
		};

		Clock clock = Clock.systemUTC();
		OutboxPoller pollerA = new OutboxPoller(outboxStore, pausingSenderA, retryPolicy, properties, clock);
		OutboxPoller pollerB = new OutboxPoller(outboxStore, kafkaSender, retryPolicy, properties, clock);

		// 3. Start Poller A asynchronously
		Future<OutboxPoller.PollResult> futureA = executor.submit(pollerA::pollOnce);
		OutboxPoller.PollResult resultB;
		try {
			// 4. Wait for Poller A to claim Batch 1 and pause mid-batch
			boolean reachedPause = pollerAPaused.await(15, TimeUnit.SECONDS);
			assertThat(reachedPause).as("Poller A must reach mid-batch pause").isTrue();
			assertThat(pollerASendCount.get()).isEqualTo(3);

			// 5. Run Poller B to completion while Poller A is paused mid-batch
			// Poller B skips Poller A's leased rows via lease fencing (next_attempt_at > now) and claims Batch 2
			resultB = pollerB.pollOnce();
			assertThat(resultB).isEqualTo(new OutboxPoller.PollResult(batchSize, batchSize, 0, 0, 0));
		}
		finally {
			// 6. Always release Poller A so it cannot remain blocked if an earlier assertion fails
			resumePollerA.countDown();
		}

		OutboxPoller.PollResult resultA = futureA.get(15, TimeUnit.SECONDS);
		assertThat(resultA).isEqualTo(new OutboxPoller.PollResult(batchSize, batchSize, 0, 0, 0));

		// 7. Verify all rows are marked PUBLISHED with published_at populated in DB
		int publishedCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'")
				.query(Integer.class)
				.single();
		assertThat(publishedCount).isEqualTo(totalRows);

		int nonPublishedCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events WHERE status != 'PUBLISHED'")
				.query(Integer.class)
				.single();
		assertThat(nonPublishedCount).isZero();

		List<Instant> publishedAts = jdbcClient.sql("SELECT published_at FROM outbox_events")
				.query(Instant.class)
				.list();
		assertThat(publishedAts).hasSize(totalRows).doesNotContainNull();

		// 8. Consume Kafka records and verify each event was delivered exactly once
		List<ConsumerRecord<String, String>> records = consumeRecords(totalRows, Duration.ofSeconds(15));
		assertThat(records).hasSize(totalRows);

		Set<String> kafkaKeys = records.stream().map(ConsumerRecord::key).collect(Collectors.toSet());
		Set<String> expectedOrderKeys = expectedOrderIds.stream().map(UUID::toString).collect(Collectors.toSet());
		assertThat(kafkaKeys).hasSize(totalRows);
		assertThat(kafkaKeys).isEqualTo(expectedOrderKeys);

		Set<String> kafkaEventIds = records.stream()
				.map(r -> headerValue(r, KafkaOutboxEventSender.HEADER_EVENT_ID))
				.collect(Collectors.toSet());
		Set<String> expectedEventIdStrings = expectedEventIds.stream().map(UUID::toString).collect(Collectors.toSet());
		assertThat(kafkaEventIds).hasSize(totalRows);
		assertThat(kafkaEventIds).isEqualTo(expectedEventIdStrings);

		// 9. Subsequent polls from both pollers are no-ops
		assertThat(pollerA.pollOnce()).isEqualTo(OutboxPoller.PollResult.EMPTY);
		assertThat(pollerB.pollOnce()).isEqualTo(OutboxPoller.PollResult.EMPTY);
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

	private List<ConsumerRecord<String, String>> consumeRecords(int expectedCount, Duration timeout) {
		Map<String, Object> props = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "concurrent-poller-it-" + UUID.randomUUID(),
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()
		);

		List<ConsumerRecord<String, String>> collected = new ArrayList<>();
		try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
			consumer.subscribe(List.of(TOPIC));
			Instant deadline = Instant.now().plus(timeout);
			while (Instant.now().isBefore(deadline) && collected.size() < expectedCount) {
				ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(250));
				polled.forEach(collected::add);
			}
			ConsumerRecords<String, String> extra = consumer.poll(Duration.ofMillis(500));
			extra.forEach(collected::add);
		}
		return collected;
	}

	private static String headerValue(ConsumerRecord<String, String> record, String headerName) {
		Header header = record.headers().lastHeader(headerName);
		assertThat(header).as("Expected Kafka header '%s'", headerName).isNotNull();
		return new String(header.value(), StandardCharsets.UTF_8);
	}

}
