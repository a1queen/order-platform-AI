package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.application.PaymentOutcomeService;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.infrastructure.persistence.JdbcPaymentOutcomeTransaction;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.client.RestTestClient;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Execution(ExecutionMode.SAME_THREAD)
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
		"order.kafka.payment-outcome-consumer.enabled=true",
		"spring.kafka.listener.auto-startup=true",
		"spring.kafka.admin.auto-create=true",
		"spring.kafka.consumer.group-id=order-payment-feedback-loop-it",
		"order.outbox.scheduling-enabled=false"
})
class PaymentOutcomeFeedbackLoopIT {

	private static final String SOURCE_TOPIC = "payment.events";
	private static final String DLT_TOPIC = "payment.events.dlt";
	private static final String CONSUMER_GROUP = "order-payment-feedback-loop-it";
	private static final int PARTITION_COUNT = 3;
	private static final int PARTITION = 1;
	private static final String CUSTOMER_ID = "11111111-1111-1111-1111-111111111111";
	private static final String PRODUCT_ID = "22222222-2222-2222-2222-222222222222";
	private static final String RAW_JSON_SECRET = "RAW_JSON_SECRET_PROVIDER_REFERENCE_84729";
	private static final String RAW_HEADER_SECRET = "RAW_HEADER_SECRET_84729";
	private static final Set<String> SAFE_DLT_HEADERS = Set.of(
			PaymentOutcomeEventV1Validator.HEADER_EVENT_ID,
			PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE,
			PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION,
			PaymentOutcomeKafkaConfiguration.DLT_ERROR_CODE_HEADER
	);
	private static final byte[] INVALID_UTF8 = {(byte) 0xc3, 0x28, (byte) 0xff};

	@Autowired
	private KafkaContainer kafkaContainer;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private KafkaTemplate<Object, Object> kafkaTemplate;

	@Autowired
	private KafkaListenerEndpointRegistry listenerRegistry;

	@Autowired
	private PaymentOutcomeHandler paymentOutcomeHandler;

	@Autowired
	private PaymentOutcomeTransaction paymentOutcomeTransaction;

	@Autowired
	private ApplicationContext applicationContext;

	@LocalServerPort
	private int port;

	private final JsonMapper jsonMapper = JsonMapper.builder().build();
	private RestTestClient restClient;

	@BeforeEach
	void setUp() throws Exception {
		jdbcClient.sql("TRUNCATE TABLE processed_events, outbox_events, order_items, orders").update();
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();

		ensureThreePartitionTopics();
		MessageListenerContainer listenerContainer = listenerRegistry.getListenerContainer(
				PaymentOutcomeKafkaConsumer.LISTENER_ID
		);
		assertThat(listenerContainer).isNotNull();
		assertThat(listenerContainer.isRunning()).isTrue();
		ContainerTestUtils.waitForAssignment(listenerContainer, PARTITION_COUNT);
		assertRealPaymentOutcomeWiring(listenerContainer);
	}

	@Test
	void appliesSucceededAndFailedOutcomesAndKeepsRedeliveriesIdempotent() throws Exception {
		UUID paidOrderId = createOrder("EUR", "12.3400");
		UUID successEventId = UUID.randomUUID();
		String succeededPayload = eventPayload(
				successEventId, paidOrderId, "payment.succeeded", "SUCCEEDED", "12.3400", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		RecordMetadata firstDelivery = sendEvent(paidOrderId, successEventId, "payment.succeeded", succeededPayload);
		awaitSourceRecordConsumed(firstDelivery);

		assertThat(getOrderStatus(paidOrderId)).isEqualTo("PAID");
		assertThat(processedEventCount(paidOrderId)).isEqualTo(1);
		Instant paidUpdatedAt = orderUpdatedAt(paidOrderId);

		RecordMetadata exactDuplicate = sendEvent(paidOrderId, successEventId, "payment.succeeded", succeededPayload);
		awaitSourceRecordConsumed(exactDuplicate);
		assertThat(getOrderStatus(paidOrderId)).isEqualTo("PAID");
		assertThat(orderUpdatedAt(paidOrderId)).isEqualTo(paidUpdatedAt);
		assertThat(processedEventCount(paidOrderId)).isEqualTo(1);

		UUID replayEventId = UUID.randomUUID();
		String sameOutcomeReplay = eventPayload(
				replayEventId, paidOrderId, "payment.succeeded", "SUCCEEDED", "12.3400", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		RecordMetadata distinctReplay = sendEvent(paidOrderId, replayEventId, "payment.succeeded", sameOutcomeReplay);
		awaitSourceRecordConsumed(distinctReplay);
		assertThat(getOrderStatus(paidOrderId)).isEqualTo("PAID");
		assertThat(orderUpdatedAt(paidOrderId)).isEqualTo(paidUpdatedAt);
		assertThat(processedEventCount(paidOrderId)).isEqualTo(2);

		UUID failedOrderId = createOrder("EUR", "7.2500");
		UUID failedEventId = UUID.randomUUID();
		String failedPayload = eventPayload(
				failedEventId, failedOrderId, "payment.failed", "FAILED", "7.2500", "EUR",
				"\"providerReference\": null,\n          \"failureReason\": \"provider-declined\","
		);
		assertThat(failedPayload).contains("\"providerReference\": null");
		RecordMetadata failedDelivery = sendEvent(failedOrderId, failedEventId, "payment.failed", failedPayload);
		awaitSourceRecordConsumed(failedDelivery);
		assertThat(getOrderStatus(failedOrderId)).isEqualTo("PAYMENT_FAILED");
		assertThat(processedEventCount(failedOrderId)).isEqualTo(1);
	}

	@Test
	void routesTerminalConflictAmountMismatchCurrencyMismatchAndUnknownOrderToDlt() throws Exception {
		UUID paidOrderId = createOrder("EUR", "12.3400");
		UUID paidEventId = UUID.randomUUID();
		String paidPayload = eventPayload(
				paidEventId, paidOrderId, "payment.succeeded", "SUCCEEDED", "12.3400", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		awaitSourceRecordConsumed(sendEvent(paidOrderId, paidEventId, "payment.succeeded", paidPayload));
		Instant paidUpdatedAt = orderUpdatedAt(paidOrderId);

		UUID conflictEventId = UUID.randomUUID();
		String conflictPayload = eventPayload(
				conflictEventId, paidOrderId, "payment.failed", "FAILED", "12.3400", "EUR",
				"\"providerReference\": null,\n          \"failureReason\": \"provider-declined\","
		);
		awaitSourceRecordConsumed(sendEvent(paidOrderId, conflictEventId, "payment.failed", conflictPayload));
		assertDltRecord(conflictEventId, "payment.failed", "INVALID_ORDER_STATE_TRANSITION", conflictPayload);
		assertThat(getOrderStatus(paidOrderId)).isEqualTo("PAID");
		assertThat(orderUpdatedAt(paidOrderId)).isEqualTo(paidUpdatedAt);
		assertThat(processedEventCount(paidOrderId)).isEqualTo(1);

		UUID amountMismatchOrderId = createOrder("EUR", "12.3400");
		Instant amountMismatchUpdatedAt = orderUpdatedAt(amountMismatchOrderId);
		UUID amountMismatchEventId = UUID.randomUUID();
		String amountMismatchPayload = eventPayload(
				amountMismatchEventId, amountMismatchOrderId, "payment.succeeded", "SUCCEEDED", "12.3401", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		awaitSourceRecordConsumed(sendEvent(
				amountMismatchOrderId, amountMismatchEventId, "payment.succeeded", amountMismatchPayload
		));
		assertDltRecord(amountMismatchEventId, "payment.succeeded", "ORDER_PAYMENT_MISMATCH", amountMismatchPayload);
		assertUnchangedCreatedOrder(amountMismatchOrderId, amountMismatchUpdatedAt);

		UUID currencyMismatchOrderId = createOrder("EUR", "12.3400");
		Instant currencyMismatchUpdatedAt = orderUpdatedAt(currencyMismatchOrderId);
		UUID currencyMismatchEventId = UUID.randomUUID();
		String currencyMismatchPayload = eventPayload(
				currencyMismatchEventId, currencyMismatchOrderId, "payment.succeeded", "SUCCEEDED", "12.3400", "USD",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		awaitSourceRecordConsumed(sendEvent(
				currencyMismatchOrderId, currencyMismatchEventId, "payment.succeeded", currencyMismatchPayload
		));
		assertDltRecord(currencyMismatchEventId, "payment.succeeded", "ORDER_PAYMENT_MISMATCH", currencyMismatchPayload);
		assertUnchangedCreatedOrder(currencyMismatchOrderId, currencyMismatchUpdatedAt);

		UUID unknownOrderId = UUID.randomUUID();
		UUID unknownEventId = UUID.randomUUID();
		String unknownPayload = eventPayload(
				unknownEventId, unknownOrderId, "payment.succeeded", "SUCCEEDED", "12.3400", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		awaitSourceRecordConsumed(sendEvent(unknownOrderId, unknownEventId, "payment.succeeded", unknownPayload));
		assertDltRecord(unknownEventId, "payment.succeeded", "ORDER_NOT_FOUND", unknownPayload);
		assertThat(orderExists(unknownOrderId)).isFalse();
		assertThat(processedEventCount(unknownOrderId)).isZero();
	}

	@Test
	void routesSchemaInvalidJsonAndInvalidUtf8ToDltWithoutDatabaseWrites() throws Exception {
		UUID orderId = createOrder("EUR", "12.3400");
		Instant initialUpdatedAt = orderUpdatedAt(orderId);

		UUID schemaInvalidEventId = UUID.randomUUID();
		String schemaInvalidPayload = eventPayload(
				schemaInvalidEventId, orderId, "payment.succeeded", "FAILED", "12.3400", "EUR",
				"\"providerReference\": \"" + RAW_JSON_SECRET + "\","
		);
		awaitSourceRecordConsumed(sendEvent(
				orderId, schemaInvalidEventId, "payment.succeeded", schemaInvalidPayload
		));
		assertDltRecord(schemaInvalidEventId, "payment.succeeded", "SCHEMA_", schemaInvalidPayload);
		assertUnchangedCreatedOrder(orderId, initialUpdatedAt);

		UUID invalidUtf8EventId = UUID.randomUUID();
		RecordMetadata invalidUtf8Delivery = sendInvalidUtf8Event(orderId, invalidUtf8EventId);
		awaitSourceRecordConsumed(invalidUtf8Delivery);
		ConsumerRecord<byte[], byte[]> invalidUtf8DltRecord = awaitDltRecord(invalidUtf8EventId);
		assertThat(invalidUtf8DltRecord.key()).isEqualTo(utf8(orderId.toString()));
		assertThat(invalidUtf8DltRecord.value()).containsExactly(INVALID_UTF8);
		assertSafeDltHeaders(
				invalidUtf8DltRecord,
				invalidUtf8EventId,
				"payment.succeeded",
				"DESERIALIZATION_FAILURE",
				null
		);
		assertUnchangedCreatedOrder(orderId, initialUpdatedAt);
	}

	private void assertRealPaymentOutcomeWiring(MessageListenerContainer listenerContainer) {
		assertThat(paymentOutcomeHandler).isInstanceOf(PaymentOutcomeService.class);
		assertThat(AopUtils.isAopProxy(paymentOutcomeTransaction)).isTrue();
		assertThat(AopUtils.getTargetClass(paymentOutcomeTransaction))
				.isEqualTo(JdbcPaymentOutcomeTransaction.class);
		assertThat(ReflectionTestUtils.getField(paymentOutcomeHandler, "transaction"))
				.isSameAs(paymentOutcomeTransaction);
		PaymentOutcomeKafkaConsumer consumer = applicationContext.getBean(PaymentOutcomeKafkaConsumer.class);
		assertThat(ReflectionTestUtils.getField(consumer, "paymentOutcomeHandler"))
				.isSameAs(paymentOutcomeHandler);
		assertThat(listenerContainer.getContainerProperties().getShutdownTimeout())
				.isEqualTo(Duration.ofSeconds(25).toMillis());
	}

	private void ensureThreePartitionTopics() throws Exception {
		try (AdminClient adminClient = AdminClient.create(Map.of(
				AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()
		))) {
			ensureThreePartitionTopic(adminClient, SOURCE_TOPIC);
			ensureThreePartitionTopic(adminClient, DLT_TOPIC);
		}
	}

	private static void ensureThreePartitionTopic(AdminClient adminClient, String topic) throws Exception {
		if (!adminClient.listTopics().names().get(10, TimeUnit.SECONDS).contains(topic)) {
			try {
				adminClient.createTopics(List.of(new NewTopic(topic, PARTITION_COUNT, (short) 1)))
						.all().get(10, TimeUnit.SECONDS);
			}
			catch (ExecutionException ex) {
				if (!(ex.getCause() instanceof TopicExistsException)) {
					throw ex;
				}
			}
		}
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (System.nanoTime() < deadline) {
			try {
				List<TopicPartitionInfo> partitions = adminClient.describeTopics(List.of(topic))
						.allTopicNames().get(2, TimeUnit.SECONDS).get(topic).partitions();
				assertThat(partitions).as("partitions for %s", topic).hasSize(PARTITION_COUNT);
				return;
			}
			catch (ExecutionException ex) {
				if (!(ex.getCause() instanceof UnknownTopicOrPartitionException)) {
					throw ex;
				}
				Thread.sleep(100);
			}
		}
		throw new AssertionError("Topic metadata did not become available for " + topic);
	}

	private UUID createOrder(String currency, String amount) throws Exception {
		String requestBody = """
				{
				  "customerId": "%s",
				  "currency": "%s",
				  "items": [
				    { "productId": "%s", "quantity": 1, "unitPrice": "%s" }
				  ]
				}
				""".formatted(CUSTOMER_ID, currency, PRODUCT_ID, amount);
		String responseBody = restClient.post()
				.uri("/api/v1/orders")
				.header("Idempotency-Key", "payment-feedback-" + UUID.randomUUID())
				.contentType(org.springframework.http.MediaType.APPLICATION_JSON)
				.body(requestBody)
				.exchange()
				.expectStatus().isCreated()
				.expectBody(String.class)
				.returnResult()
				.getResponseBody();
		JsonNode response = jsonMapper.readTree(responseBody);
		UUID orderId = UUID.fromString(response.get("id").asString());
		assertThat(getOrderStatus(orderId)).isEqualTo("CREATED");
		return orderId;
	}

	private String getOrderStatus(UUID orderId) throws Exception {
		String responseBody = restClient.get()
				.uri("/api/v1/orders/" + orderId)
				.exchange()
				.expectStatus().isOk()
				.expectBody(String.class)
				.returnResult()
				.getResponseBody();
		return jsonMapper.readTree(responseBody).get("status").asString();
	}

	private RecordMetadata sendEvent(UUID orderId, UUID eventId, String eventType, String payload) throws Exception {
		ProducerRecord<Object, Object> record = new ProducerRecord<>(
				SOURCE_TOPIC, PARTITION, orderId.toString(), payload
		);
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, utf8(eventId.toString()));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, utf8(eventType));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, utf8("1"));
		record.headers().add("sensitive-test-header", utf8(RAW_HEADER_SECRET));
		return kafkaTemplate.send(record).get(10, TimeUnit.SECONDS).getRecordMetadata();
	}

	private RecordMetadata sendInvalidUtf8Event(UUID orderId, UUID eventId) throws Exception {
		Properties producerProperties = new Properties();
		producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
		producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
		try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
				producerProperties, new ByteArraySerializer(), new ByteArraySerializer()
		)) {
			ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(
					SOURCE_TOPIC, PARTITION, utf8(orderId.toString()), INVALID_UTF8
			);
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, utf8(eventId.toString()));
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, utf8("payment.succeeded"));
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, utf8("1"));
			record.headers().add("sensitive-test-header", utf8(RAW_HEADER_SECRET));
			return producer.send(record).get(10, TimeUnit.SECONDS);
		}
	}

	private void awaitSourceRecordConsumed(RecordMetadata metadata) throws Exception {
		try (AdminClient adminClient = AdminClient.create(Map.of(
				AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()
		))) {
			awaitCondition(() -> {
				Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> offsets = adminClient
						.listConsumerGroupOffsets(CONSUMER_GROUP)
						.partitionsToOffsetAndMetadata()
						.get(5, TimeUnit.SECONDS);
				org.apache.kafka.clients.consumer.OffsetAndMetadata committed = offsets.get(
						new TopicPartition(SOURCE_TOPIC, metadata.partition())
				);
				return committed != null && committed.offset() > metadata.offset();
			}, Duration.ofSeconds(20), "listener to commit the source record offset");
		}
	}

	private void assertDltRecord(
			UUID eventId,
			String eventType,
			String expectedErrorCode,
			String originalPayload
	) throws Exception {
		ConsumerRecord<byte[], byte[]> record = awaitDltRecord(eventId);
		assertThat(record.key()).isEqualTo(utf8(findOrderIdFromPayload(originalPayload)));
		assertThat(record.partition()).isEqualTo(PARTITION);
		assertThat(new String(record.value(), StandardCharsets.UTF_8)).isEqualTo(originalPayload);
		assertSafeDltHeaders(record, eventId, eventType, expectedErrorCode, originalPayload);
	}

	private ConsumerRecord<byte[], byte[]> awaitDltRecord(UUID eventId) throws Exception {
		Properties consumerProperties = new Properties();
		consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
		consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-feedback-dlt-it-" + UUID.randomUUID());
		consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
		consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(
				consumerProperties, new ByteArrayDeserializer(), new ByteArrayDeserializer()
		)) {
			TopicPartition dltPartition = new TopicPartition(DLT_TOPIC, PARTITION);
			consumer.assign(List.of(dltPartition));
			consumer.seekToBeginning(List.of(dltPartition));
			long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
			while (System.nanoTime() < deadline) {
				for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(250))) {
					Header header = record.headers().lastHeader(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID);
					if (header != null && eventId.toString().equals(new String(header.value(), StandardCharsets.UTF_8))) {
						return record;
					}
				}
			}
		}
		throw new AssertionError("Expected payment outcome DLT record not found for event " + eventId);
	}

	private static void assertSafeDltHeaders(
			ConsumerRecord<byte[], byte[]> record,
			UUID eventId,
			String eventType,
			String expectedErrorCode,
			String originalPayload
	) {
		List<Header> headers = StreamSupport.stream(record.headers().spliterator(), false).toList();
		assertThat(headers).extracting(Header::key).containsExactlyInAnyOrderElementsOf(SAFE_DLT_HEADERS);
		Map<String, String> headerValues = headers.stream().collect(Collectors.toMap(
				Header::key,
				header -> new String(header.value(), StandardCharsets.UTF_8)
		));
		assertThat(headerValues).hasSize(SAFE_DLT_HEADERS.size());
		assertThat(headerValues.get(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID)).isEqualTo(eventId.toString());
		assertThat(headerValues.get(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE)).isEqualTo(eventType);
		assertThat(headerValues.get(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION)).isEqualTo("1");
		String errorCode = headerValues.get(PaymentOutcomeKafkaConfiguration.DLT_ERROR_CODE_HEADER);
		assertThat(errorCode).matches("[A-Z][A-Z0-9_-]{0,63}");
		if (expectedErrorCode.endsWith("_")) {
			assertThat(errorCode).startsWith(expectedErrorCode);
		}
		else {
			assertThat(errorCode).isEqualTo(expectedErrorCode);
		}
		String allHeaderValues = String.join("\n", headerValues.values());
		assertThat(allHeaderValues)
				.doesNotContain("12.3400", "12.3401", "7.2500", "EUR", "USD", "GBP", RAW_JSON_SECRET, RAW_HEADER_SECRET)
				.doesNotContain("\"payload\"", "\"amount\"", "\"currency\"");
		if (originalPayload != null) {
			assertThat(allHeaderValues).doesNotContain(originalPayload);
		}
	}

	private void assertUnchangedCreatedOrder(UUID orderId, Instant expectedUpdatedAt) throws Exception {
		assertThat(getOrderStatus(orderId)).isEqualTo("CREATED");
		assertThat(orderUpdatedAt(orderId)).isEqualTo(expectedUpdatedAt);
		assertThat(processedEventCount(orderId)).isZero();
	}

	private long processedEventCount(UUID orderId) {
		return jdbcClient.sql("SELECT COUNT(*) FROM processed_events WHERE order_id = :orderId")
				.param("orderId", orderId)
				.query(Long.class)
				.single();
	}

	private Instant orderUpdatedAt(UUID orderId) {
		return jdbcClient.sql("SELECT updated_at FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query((rs, _) -> rs.getObject("updated_at", OffsetDateTime.class).withOffsetSameInstant(ZoneOffset.UTC).toInstant())
				.single();
	}

	private boolean orderExists(UUID orderId) {
		return jdbcClient.sql("SELECT COUNT(*) FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query(Long.class)
				.single() == 1;
	}

	private static String eventPayload(
			UUID eventId,
			UUID orderId,
			String eventType,
			String status,
			String amount,
			String currency,
			String outcomeFields
	) {
		return """
				{
				  "eventId": "%s",
				  "eventType": "%s",
				  "schemaVersion": 1,
				  "occurredAt": "2026-07-14T12:34:56.123456Z",
				  "aggregateId": "%s",
				  "payload": {
				    "paymentId": "%s",
				    "orderId": "%s",
				    "amount": "%s",
				    "currency": "%s",
				    "provider": "TEST_PROVIDER",
				    %s
				    "status": "%s"
				  }
				}
				""".formatted(eventId, eventType, orderId, UUID.randomUUID(), orderId, amount, currency, outcomeFields, status);
	}

	private static String findOrderIdFromPayload(String payload) throws Exception {
		return JsonMapper.builder().build().readTree(payload).get("payload").get("orderId").asString();
	}

	private static byte[] utf8(String value) {
		return value.getBytes(StandardCharsets.UTF_8);
	}

	private static void awaitCondition(CheckedCondition condition, Duration timeout, String description) throws Exception {
		long deadline = System.nanoTime() + timeout.toNanos();
		while (System.nanoTime() < deadline) {
			if (condition.isMet()) {
				return;
			}
			Thread.sleep(100);
		}
		throw new AssertionError("Timed out waiting for " + description);
	}

	@FunctionalInterface
	private interface CheckedCondition {
		boolean isMet() throws Exception;
	}

}