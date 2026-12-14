package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.application.InvalidOrderStateTransitionException;
import com.orderplatform.order_service.application.OrderNotFoundForPaymentEventException;
import com.orderplatform.order_service.application.OrderPaymentMismatchException;
import com.orderplatform.order_service.application.PaymentMismatchReason;
import com.orderplatform.order_service.application.PaymentOutcome;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import com.orderplatform.order_service.application.PaymentOutcomeResult;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import com.orderplatform.order_service.domain.OrderStatus;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.kafka.KafkaContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("integration")
@Execution(ExecutionMode.SAME_THREAD)
@Import({TestcontainersConfiguration.class, PaymentOutcomeKafkaConsumerIT.HandlerTestConfiguration.class})
@SpringBootTest
@TestPropertySource(properties = {
		"order.kafka.payment-outcome-consumer.enabled=true",
		"spring.kafka.admin.auto-create=true",
		"spring.kafka.listener.auto-startup=false",
		"spring.kafka.consumer.group-id=order-payment-outcome-it"
})
class PaymentOutcomeKafkaConsumerIT {

	private static final String SOURCE_TOPIC = "payment.events";
	private static final String DLT_TOPIC = "payment.events.dlt";
	private static final int PARTITION = 1;
	private static final Object SOURCE_TOPIC_CREATION_LOCK = new Object();
	private static final String ORDER_ID = "99999999-8888-7777-6666-555555555555";
	private static final String PAYMENT_ID = "20000000-0000-4000-8000-000000000001";

	@Autowired
	private KafkaContainer kafkaContainer;

	@Autowired
	private KafkaListenerEndpointRegistry listenerRegistry;

	@Autowired
	private KafkaTemplate<Object, Object> kafkaTemplate;

	@Autowired
	private ConsumerFactory<Object, Object> consumerFactory;

	@Autowired
	private Environment environment;

	@Autowired
	private PaymentOutcomeHandler handler;

	private MessageListenerContainer listenerContainer;

	@BeforeEach
	void createSourceTopicAndStartListener() throws Exception {
		createThreePartitionSourceTopic();
		reset(handler);
		listenerContainer = listenerRegistry.getListenerContainer(PaymentOutcomeKafkaConsumer.LISTENER_ID);
		assertThat(listenerContainer).isNotNull();
		listenerContainer.start();
	}

	@AfterEach
	void stopListener() {
		if (listenerContainer != null && listenerContainer.isRunning()) {
			listenerContainer.stop();
		}
	}

	@ParameterizedTest
	@ValueSource(strings = {"Applied", "SkippedDuplicateEvent", "SkippedSameOutcome"})
	void handlesEachB0SuccessOutcome(String resultKind) throws Exception {
		String eventId = UUID.randomUUID().toString();
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenAnswer(invocation -> {
			PaymentOutcomeCommand command = invocation.getArgument(0);
			return resultFor(resultKind, command);
		});

		sendEvent(eventId, "payment.succeeded", successfulPayload(eventId));

		org.mockito.ArgumentCaptor<PaymentOutcomeCommand> commandCaptor =
				org.mockito.ArgumentCaptor.forClass(PaymentOutcomeCommand.class);
		verify(handler, timeout(10000).times(1)).handle(commandCaptor.capture());
		assertThat(commandCaptor.getValue().amount()).isEqualByComparingTo("0.0042");
		assertThat(commandCaptor.getValue().amount().scale()).isEqualTo(4);
		assertThat(commandCaptor.getValue().outcome()).isEqualTo(PaymentOutcome.SUCCEEDED);
	}

	@Test
	void usesStrictUtf8DelegatesFromTheProductionKafkaConfiguration() {
		Map<String, Object> consumerProperties = consumerFactory.getConfigurationProperties();

		assertThat(environment.getProperty("spring.kafka.consumer.auto-offset-reset")).isEqualTo("earliest");
		assertThat(consumerProperties.get(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG))
				.isEqualTo(org.springframework.kafka.support.serializer.ErrorHandlingDeserializer.class);
		assertThat(consumerProperties.get(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG))
				.isEqualTo(org.springframework.kafka.support.serializer.ErrorHandlingDeserializer.class);
		assertThat(consumerProperties.get("spring.deserializer.key.delegate.class"))
				.isEqualTo(StrictUtf8StringDeserializer.class.getName());
		assertThat(consumerProperties.get("spring.deserializer.value.delegate.class"))
				.isEqualTo(StrictUtf8StringDeserializer.class.getName());
	}

	@Test
	void mapsFailedOutcomeToTheB0Command() throws Exception {
		String eventId = UUID.randomUUID().toString();
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenAnswer(invocation -> {
			PaymentOutcomeCommand command = invocation.getArgument(0);
			return new PaymentOutcomeResult.Applied(command.eventId(), command.orderId(), command.outcome());
		});

		sendEvent(eventId, "payment.failed", failedPayload(eventId));

		org.mockito.ArgumentCaptor<PaymentOutcomeCommand> commandCaptor =
				org.mockito.ArgumentCaptor.forClass(PaymentOutcomeCommand.class);
		verify(handler, timeout(10000)).handle(commandCaptor.capture());
		assertThat(commandCaptor.getValue().outcome()).isEqualTo(PaymentOutcome.FAILED);
	}

	@Test
	void retriesTransientHandlerFailureThenHandlesSuccessfully() throws Exception {
		String eventId = UUID.randomUUID().toString();
		AtomicInteger attempts = new AtomicInteger();
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenAnswer(invocation -> {
			PaymentOutcomeCommand command = invocation.getArgument(0);
			if (attempts.incrementAndGet() < 3) {
				throw new IllegalStateException("RAW_PAYLOAD_VALUE_84729");
			}
			return new PaymentOutcomeResult.Applied(command.eventId(), command.orderId(), command.outcome());
		});

		sendEvent(eventId, "payment.succeeded", successfulPayload(eventId));

		verify(handler, timeout(15000).times(3)).handle(any(PaymentOutcomeCommand.class));
		assertThat(attempts.get()).isEqualTo(3);
	}

	@Test
	void sendsExhaustedTransientFailureToDltWithOnlySafeFailureMetadata() throws Exception {
		String eventId = UUID.randomUUID().toString();
		when(handler.handle(any(PaymentOutcomeCommand.class)))
				.thenThrow(new IllegalStateException("RAW_PAYLOAD_VALUE_84729"));

		sendEvent(eventId, "payment.succeeded", successfulPayload(eventId));

		verify(handler, timeout(15000).times(3)).handle(any(PaymentOutcomeCommand.class));
		assertDltRecord(eventId, "PAYMENT_OUTCOME_HANDLER_FAILURE", successfulPayload(eventId));
	}

	@ParameterizedTest
	@MethodSource("nonRetryableHandlerFailures")
	void routesB0AndDataIntegrityFailuresDirectlyToDlt(RuntimeException failure, String safeCode) throws Exception {
		String eventId = UUID.randomUUID().toString();
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenThrow(failure);

		sendEvent(eventId, "payment.succeeded", successfulPayload(eventId));

		verify(handler, timeout(8000).times(1)).handle(any(PaymentOutcomeCommand.class));
		assertDltRecord(eventId, safeCode, successfulPayload(eventId));
	}

	@Test
	void sendsMalformedJsonToDltWithoutIncludingPayloadInGeneratedHeaders() throws Exception {
		String eventId = UUID.randomUUID().toString();
		String malformed = "{PAYLOAD_SECRET_84729";

		sendEvent(eventId, "payment.succeeded", malformed);

		assertDltRecord(eventId, "JSON_MALFORMED", malformed);
		verify(handler, times(0)).handle(any(PaymentOutcomeCommand.class));
	}

	@Test
	void routesSchemaViolationToDltWithSanitizedHeadersAndOriginalPayload() throws Exception {
		String eventId = UUID.randomUUID().toString();
		String secret = "PAYLOAD_VALUE_SECRET_84729";
		String invalidPayload = successfulPayload(eventId).replace("0.0042", secret);

		sendEvent(eventId, "payment.succeeded", invalidPayload, secret);

		assertDltRecord(eventId, "SCHEMA_", invalidPayload);
	}

	@Test
	void routesRawKeyAndValueDeserializationFailuresUsingByteArraySerializers() throws Exception {
		String eventId = UUID.randomUUID().toString();
		byte[] rawKey = new byte[] {(byte) 0xc3, 0x28};
		byte[] rawValue = new byte[] {(byte) 0xff, 0x00, 0x7f};
		Properties producerProperties = new Properties();
		producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
		producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
		try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
				producerProperties, new ByteArraySerializer(), new ByteArraySerializer()
		)) {
			ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(SOURCE_TOPIC, PARTITION, rawKey, rawValue);
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, utf8(eventId));
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, utf8("payment.succeeded"));
			record.headers().add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, utf8("1"));
			producer.send(record).get(10, TimeUnit.SECONDS);
		}

		ConsumerRecord<byte[], byte[]> dltRecord = awaitDltRecord(eventId);
		assertThat(dltRecord.key()).containsExactly(rawKey);
		assertThat(dltRecord.value()).containsExactly(rawValue);
		assertSafeDltHeaders(dltRecord, "DESERIALIZATION_FAILURE");
	}

	@Test
	void recoveredOffsetAllowsNextRecordOnTheSamePartitionToBeHandled() throws Exception {
		String badEventId = UUID.randomUUID().toString();
		sendEvent(badEventId, "payment.succeeded", "not-json");
		assertDltRecord(badEventId, "JSON_MALFORMED", "not-json");

		String goodEventId = UUID.randomUUID().toString();
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenAnswer(invocation -> {
			PaymentOutcomeCommand command = invocation.getArgument(0);
			return new PaymentOutcomeResult.Applied(command.eventId(), command.orderId(), command.outcome());
		});
		sendEvent(goodEventId, "payment.succeeded", successfulPayload(goodEventId));

		verify(handler, timeout(10000)).handle(any(PaymentOutcomeCommand.class));
	}

	@Test
	void listenerUsesConfiguredGracefulShutdownTimeout() {
		assertThat(listenerContainer.isRunning()).isTrue();
		assertThat(listenerContainer.getContainerProperties().getShutdownTimeout())
				.isEqualTo(Duration.ofSeconds(25).toMillis());

		listenerContainer.stop();

		assertThat(listenerContainer.isRunning()).isFalse();
	}

	private void createThreePartitionSourceTopic() throws Exception {
		synchronized (SOURCE_TOPIC_CREATION_LOCK) {
			try (AdminClient adminClient = AdminClient.create(Map.of(
					AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()
			))) {
				if (!adminClient.listTopics().names().get(10, TimeUnit.SECONDS).contains(SOURCE_TOPIC)) {
					try {
						adminClient.createTopics(List.of(new NewTopic(SOURCE_TOPIC, 3, (short) 1)))
								.all().get(10, TimeUnit.SECONDS);
					}
					catch (ExecutionException ex) {
						if (!(ex.getCause() instanceof TopicExistsException)) {
							throw ex;
						}
					}
				}
				assertThat(awaitSourceTopicPartitions(adminClient)).hasSize(3);
			}
		}
	}

	private static List<TopicPartitionInfo> awaitSourceTopicPartitions(AdminClient adminClient) throws Exception {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (System.nanoTime() < deadline) {
			try {
				return adminClient.describeTopics(List.of(SOURCE_TOPIC)).allTopicNames()
						.get(2, TimeUnit.SECONDS).get(SOURCE_TOPIC).partitions();
			}
			catch (ExecutionException ex) {
				if (!(ex.getCause() instanceof UnknownTopicOrPartitionException)) {
					throw ex;
				}
				Thread.sleep(100);
			}
		}
		throw new AssertionError("Source topic metadata did not become available");
	}

	private void sendEvent(String eventId, String eventType, String payload) throws Exception {
		sendEvent(eventId, eventType, payload, null);
	}

	private void sendEvent(String eventId, String eventType, String payload, String unsafeHeaderValue) throws Exception {
		ProducerRecord<Object, Object> record = new ProducerRecord<>(SOURCE_TOPIC, PARTITION, ORDER_ID, payload);
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, utf8(eventId));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, utf8(eventType));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, utf8("1"));
		if (unsafeHeaderValue != null) {
			record.headers().add("sensitive-test-header", utf8(unsafeHeaderValue));
		}
		kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
	}

	private void assertDltRecord(String eventId, String errorCode, String originalPayload) throws Exception {
		ConsumerRecord<byte[], byte[]> dltRecord = awaitDltRecord(eventId);
		assertThat(dltRecord.key()).isEqualTo(utf8(ORDER_ID));
		assertThat(dltRecord.partition()).isEqualTo(PARTITION);
		assertThat(new String(dltRecord.value(), StandardCharsets.UTF_8)).isEqualTo(originalPayload);
		assertSafeDltHeaders(dltRecord, errorCode);
	}

	private ConsumerRecord<byte[], byte[]> awaitDltRecord(String eventId) throws Exception {
		Properties consumerProperties = new Properties();
		consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
		consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-outcome-dlt-it-" + UUID.randomUUID());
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
					if (header != null && eventId.equals(new String(header.value(), StandardCharsets.UTF_8))) {
						return record;
					}
				}
			}
		}
		throw new AssertionError("Expected DLT record not found");
	}

	private static void assertSafeDltHeaders(ConsumerRecord<byte[], byte[]> record, String expectedErrorCode) {
		Header errorCode = record.headers().lastHeader(PaymentOutcomeKafkaConfiguration.DLT_ERROR_CODE_HEADER);
		assertThat(errorCode).isNotNull();
		String actualErrorCode = new String(errorCode.value(), StandardCharsets.UTF_8);
		if (expectedErrorCode.endsWith("_")) {
			assertThat(actualErrorCode).startsWith(expectedErrorCode);
		}
		else {
			assertThat(actualErrorCode).isEqualTo(expectedErrorCode);
		}
		assertThat(record.headers().lastHeader("kafka_dlt-exception-fqcn")).isNull();
		assertThat(record.headers().lastHeader("kafka_dlt-exception-message")).isNull();
		assertThat(record.headers().lastHeader("kafka_dlt-exception-stacktrace")).isNull();
		assertThat(record.headers().lastHeader("springDeserializerExceptionKey")).isNull();
		assertThat(record.headers().lastHeader("springDeserializerExceptionValue")).isNull();
		assertThat(record.headers().lastHeader("sensitive-test-header")).isNull();
		for (Header header : record.headers()) {
			assertThat(header.key().toLowerCase(java.util.Locale.ROOT)).doesNotContain("exception");
			assertThat(new String(header.value(), StandardCharsets.UTF_8)).doesNotContain("PAYLOAD_VALUE_SECRET_84729");
		}
	}

	private static PaymentOutcomeResult resultFor(String resultKind, PaymentOutcomeCommand command) {
		return switch (resultKind) {
			case "Applied" -> new PaymentOutcomeResult.Applied(command.eventId(), command.orderId(), command.outcome());
			case "SkippedDuplicateEvent" -> new PaymentOutcomeResult.SkippedDuplicateEvent(command.eventId(), command.orderId());
			case "SkippedSameOutcome" -> new PaymentOutcomeResult.SkippedSameOutcome(
					command.eventId(), command.orderId(), command.outcome()
			);
			default -> throw new IllegalArgumentException("Unsupported test result");
		};
	}

	private static Stream<Arguments> nonRetryableHandlerFailures() {
		UUID orderId = UUID.fromString(ORDER_ID);
		return Stream.of(
				Arguments.of(new OrderNotFoundForPaymentEventException(orderId), "ORDER_NOT_FOUND"),
				Arguments.of(new OrderPaymentMismatchException(orderId, PaymentMismatchReason.AMOUNT), "ORDER_PAYMENT_MISMATCH"),
				Arguments.of(new InvalidOrderStateTransitionException(
						orderId, OrderStatus.CREATED, PaymentOutcome.SUCCEEDED
				), "INVALID_ORDER_STATE_TRANSITION"),
				Arguments.of(new DataIntegrityViolationException("RAW_DATABASE_VALUE"), "DATA_INTEGRITY_VIOLATION")
		);
	}

	private static byte[] utf8(String value) {
		return value.getBytes(StandardCharsets.UTF_8);
	}

	private static String successfulPayload(String eventId) {
		return eventPayload(eventId, "payment.succeeded", "SUCCEEDED",
				"\"providerReference\":\"provider-reference\",");
	}

	private static String failedPayload(String eventId) {
		return eventPayload(eventId, "payment.failed", "FAILED", "\"failureReason\":\"provider-declined\",");
	}

	private static String eventPayload(String eventId, String eventType, String status, String outcomeField) {
		return """
				{
				  "eventId": "%s",
				  "eventType": "%s",
				  "schemaVersion": 1,
				  "occurredAt": "2026-05-01T12:35:01.654321Z",
				  "aggregateId": "%s",
				  "payload": {
				    "paymentId": "%s",
				    "orderId": "%s",
				    "amount": "0.0042",
				    "currency": "PLN",
				    "provider": "BLIK",
				    %s
				    "status": "%s"
				  }
				}
				""".formatted(eventId, eventType, ORDER_ID, PAYMENT_ID, ORDER_ID, outcomeField, status);
	}

	@TestConfiguration(proxyBeanMethods = false)
	static class HandlerTestConfiguration {

		@Bean
		@Primary
		PaymentOutcomeHandler testPaymentOutcomeHandler() {
			return mock(PaymentOutcomeHandler.class);
		}

	}

}