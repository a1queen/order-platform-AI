package com.orderplatform.order_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.api.OrderController;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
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
@TestPropertySource(properties = "order.outbox.topic=order.events.e2e")
class OutboxPublisherIT {

	private static final String TOPIC = "order.events.e2e";
	private static final String ORDERS_PATH = "/api/v1/orders";
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";
	private static final String PRODUCT_B = "33333333-3333-3333-3333-333333333333";

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@LocalServerPort
	private int port;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private OutboxPoller outboxPoller;

	@Autowired
	private KafkaContainer kafkaContainer;

	private RestTestClient restClient;

	@BeforeEach
	void setUp() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	@Test
	void publishesPendingOrderCreatedEventToKafkaWithKeyHeadersAndValidSchemaAndMarksRowPublished() {
		String idempotencyKey = "idem-e2e-" + UUID.randomUUID();
		String requestBody = """
				{
				  "customerId": "%s",
				  "currency": "EUR",
				  "items": [
				    { "productId": "%s", "quantity": 2, "unitPrice": 12.50 },
				    { "productId": "%s", "quantity": 1, "unitPrice": "4.9999" }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A, PRODUCT_B);

		var createResponse = restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.exchange()
				.expectStatus().isCreated()
				.expectBody(String.class)
				.returnResult();

		JsonNode orderJson = jsonMapper.readTree(createResponse.getResponseBody());
		UUID orderId = UUID.fromString(orderJson.get("id").asString());
		Instant orderCreatedAt = Instant.parse(orderJson.get("createdAt").asString());

		// Replay (200) and conflict (409) before polling must not enqueue additional events
		restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(requestBody)
				.exchange()
				.expectStatus().isOk();

		String conflictingBody = """
				{
				  "customerId": "%s",
				  "currency": "USD",
				  "items": [
				    { "productId": "%s", "quantity": 5, "unitPrice": 10.00 }
				  ]
				}
				""".formatted(CUSTOMER_ID, PRODUCT_A);

		restClient.post()
				.uri(ORDERS_PATH)
				.header(OrderController.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
				.contentType(MediaType.APPLICATION_JSON)
				.body(conflictingBody)
				.exchange()
				.expectStatus().isEqualTo(HttpStatus.CONFLICT);

		UUID outboxEventId = jdbcClient.sql("SELECT id FROM outbox_events WHERE aggregate_id = ?")
				.param(orderId)
				.query(UUID.class)
				.single();

		OutboxPoller.PollResult firstPoll = outboxPoller.pollOnce();
		assertThat(firstPoll).isEqualTo(new OutboxPoller.PollResult(1, 1, 0, 0, 0));

		// Subsequent poll is a no-op once marked PUBLISHED
		OutboxPoller.PollResult secondPoll = outboxPoller.pollOnce();
		assertThat(secondPoll).isEqualTo(OutboxPoller.PollResult.EMPTY);

		Map<String, Object> publishedRow = jdbcClient.sql("""
				SELECT status, retry_count, published_at, last_error
				FROM outbox_events
				WHERE id = ?
				""")
				.param(outboxEventId)
				.query()
				.singleRow();

		assertThat(publishedRow.get("status")).isEqualTo("PUBLISHED");
		assertThat(publishedRow.get("retry_count")).isEqualTo(0);
		assertThat(publishedRow.get("published_at")).isNotNull();
		assertThat(publishedRow.get("last_error")).isNull();

		List<ConsumerRecord<String, String>> records = consumeRecords(1, Duration.ofSeconds(15));
		assertThat(records).hasSize(1);

		ConsumerRecord<String, String> record = records.getFirst();
		assertThat(record.topic()).isEqualTo(TOPIC);
		assertThat(record.key()).isEqualTo(orderId.toString());
		assertThat(headerValue(record, KafkaOutboxEventSender.HEADER_EVENT_ID)).isEqualTo(outboxEventId.toString());
		assertThat(headerValue(record, KafkaOutboxEventSender.HEADER_EVENT_TYPE)).isEqualTo("order.created");
		assertThat(headerValue(record, KafkaOutboxEventSender.HEADER_SCHEMA_VERSION)).isEqualTo("1");

		OutboxEventJsonSerializerTest.assertConformsToOrderCreatedV1Schema(record.value());

		JsonNode envelope = jsonMapper.readTree(record.value());
		assertThat(envelope.get("eventId").asString()).isEqualTo(outboxEventId.toString());
		assertThat(envelope.get("eventType").asString()).isEqualTo("order.created");
		assertThat(envelope.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(envelope.get("aggregateId").asString()).isEqualTo(orderId.toString());
		assertThat(envelope.get("occurredAt").asString())
				.matches("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{6}Z$");
		assertThat(Instant.parse(envelope.get("occurredAt").asString())).isEqualTo(orderCreatedAt);

		JsonNode payload = envelope.get("payload");
		assertThat(payload.get("orderId").asString()).isEqualTo(orderId.toString());
		assertThat(payload.get("customerId").asString()).isEqualTo(CUSTOMER_ID);
		assertThat(payload.get("currency").asString()).isEqualTo("EUR");
		assertThat(payload.get("totalAmount").asString()).isEqualTo("29.9999");
		assertThat(payload.get("status").asString()).isEqualTo("CREATED");
		assertThat(payload.get("items").size()).isEqualTo(2);
	}

	private List<ConsumerRecord<String, String>> consumeRecords(int expectedCount, Duration timeout) {
		Map<String, Object> props = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "outbox-publisher-it-" + UUID.randomUUID(),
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
			// Poll one extra short window to verify no unexpected duplicate records arrive
			ConsumerRecords<String, String> extra = consumer.poll(Duration.ofMillis(300));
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
