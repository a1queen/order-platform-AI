package com.orderplatform.payment_service.infrastructure.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaAdmin;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

final class OrderEventsKafkaTestFixtures {

	static final String ORDER_CREATED_V1_FIXTURE_PATH = "/fixtures/order-created.v1.valid.json";

	private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();
	private static final String VALID_ORDER_CREATED_V1_JSON = loadFixture(ORDER_CREATED_V1_FIXTURE_PATH);

	private OrderEventsKafkaTestFixtures() {
	}

	static String loadFixture(String classpathPath) {
		if (classpathPath == null || classpathPath.isBlank()) {
			throw new IllegalArgumentException("Fixture classpath path must not be null or blank");
		}
		String normalizedPath = classpathPath.startsWith("/") ? classpathPath.substring(1) : classpathPath;
		if (normalizedPath.isBlank() || normalizedPath.startsWith("/")) {
			throw new IllegalArgumentException("Fixture classpath path must reference a specific resource: " + classpathPath);
		}
		try (InputStream stream = OrderEventsKafkaTestFixtures.class.getClassLoader().getResourceAsStream(normalizedPath)) {
			if (stream == null) {
				throw new IllegalStateException("Fixture not found on classpath: " + classpathPath);
			}
			return new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
		}
		catch (IOException ex) {
			throw new IllegalStateException("Failed to read fixture: " + classpathPath, ex);
		}
	}

	static String buildOrderCreatedJson(UUID eventId, UUID orderId, String currency, String totalAmount) {
		ObjectNode root = (ObjectNode) JSON_MAPPER.readTree(VALID_ORDER_CREATED_V1_JSON);
		root.put("eventId", eventId.toString());
		root.put("aggregateId", orderId.toString());
		ObjectNode payload = (ObjectNode) root.get("payload");
		payload.put("orderId", orderId.toString());
		payload.put("currency", currency);
		payload.put("totalAmount", totalAmount);
		return JSON_MAPPER.writeValueAsString(root);
	}

	static void ensureTopicExists(KafkaAdmin kafkaAdmin, String topicName, int partitions) throws Exception {
		try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			try {
				adminClient.createTopics(List.of(new NewTopic(topicName, partitions, (short) 1)))
						.all()
						.get(15, TimeUnit.SECONDS);
			}
			catch (ExecutionException ex) {
				if (!(ex.getCause() instanceof TopicExistsException)) {
					throw ex;
				}
			}
		}
	}

	static ProducerRecord<Object, Object> orderCreatedRecord(
			String topic,
			UUID orderId,
			UUID eventId,
			String jsonPayload
	) {
		return orderCreatedRecord(topic, null, orderId, eventId, jsonPayload);
	}

	static ProducerRecord<Object, Object> orderCreatedRecord(
			String topic,
			Integer partition,
			UUID orderId,
			UUID eventId,
			String jsonPayload
	) {
		ProducerRecord<Object, Object> record = new ProducerRecord<>(topic, partition, orderId.toString(), jsonPayload);
		record.headers().add(new RecordHeader(
				OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID,
				eventId.toString().getBytes(StandardCharsets.UTF_8)
		));
		record.headers().add(new RecordHeader(
				OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				OrderCreatedEventV1ContractValidator.EVENT_TYPE_ORDER_CREATED.getBytes(StandardCharsets.UTF_8)
		));
		record.headers().add(new RecordHeader(
				OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION,
				OrderCreatedEventV1ContractValidator.SUPPORTED_SCHEMA_VERSION_HEADER.getBytes(StandardCharsets.UTF_8)
		));
		return record;
	}

}
