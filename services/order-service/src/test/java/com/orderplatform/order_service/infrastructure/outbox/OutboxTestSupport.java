package com.orderplatform.order_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.api.OrderController;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.client.RestTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

final class OutboxTestSupport {

	static final String ORDERS_PATH = "/api/v1/orders";
	static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	static final String PRODUCT_A = "22222222-2222-2222-2222-222222222222";

	private OutboxTestSupport() {
	}

	static UUID postSingleItemOrder(
			RestTestClient restClient,
			JsonMapper jsonMapper,
			String idempotencyKey
	) {
		Objects.requireNonNull(restClient, "restClient must not be null");
		Objects.requireNonNull(jsonMapper, "jsonMapper must not be null");
		Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");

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

	static List<ConsumerRecord<String, String>> consumeRecords(
			String bootstrapServers,
			String topic,
			String groupPrefix,
			int expectedCount,
			Duration timeout,
			Duration quietWindow
	) {
		Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
		Objects.requireNonNull(topic, "topic must not be null");
		Objects.requireNonNull(groupPrefix, "groupPrefix must not be null");
		Objects.requireNonNull(timeout, "timeout must not be null");
		Objects.requireNonNull(quietWindow, "quietWindow must not be null");
		if (expectedCount <= 0) {
			throw new IllegalArgumentException("expectedCount must be positive");
		}
		if (timeout.isZero() || timeout.isNegative()) {
			throw new IllegalArgumentException("timeout must be positive");
		}
		if (quietWindow.isNegative()) {
			throw new IllegalArgumentException("quietWindow must not be negative");
		}

		Map<String, Object> props = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
				ConsumerConfig.GROUP_ID_CONFIG, groupPrefix + UUID.randomUUID(),
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()
		);

		List<ConsumerRecord<String, String>> collected = new ArrayList<>();
		try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
			consumer.subscribe(List.of(topic));
			long deadline = System.nanoTime() + timeout.toNanos();
			long maxPollNanos = Duration.ofMillis(250).toNanos();
			long remainingNanos;
			while ((remainingNanos = deadline - System.nanoTime()) > 0 && collected.size() < expectedCount) {
				Duration pollTimeout = Duration.ofNanos(Math.min(maxPollNanos, remainingNanos));
				ConsumerRecords<String, String> polled = consumer.poll(pollTimeout);
				polled.forEach(collected::add);
			}
			if (!quietWindow.isZero()) {
				ConsumerRecords<String, String> extra = consumer.poll(quietWindow);
				extra.forEach(collected::add);
			}
		}
		return collected;
	}

	static String headerValue(ConsumerRecord<String, String> record, String headerName) {
		Objects.requireNonNull(record, "record must not be null");
		Objects.requireNonNull(headerName, "headerName must not be null");
		Header header = record.headers().lastHeader(headerName);
		assertThat(header).as("Expected Kafka header '%s'", headerName).isNotNull();
		assertThat(header.value()).as("Expected non-null value for Kafka header '%s'", headerName).isNotNull();
		return new String(header.value(), StandardCharsets.UTF_8);
	}

}
