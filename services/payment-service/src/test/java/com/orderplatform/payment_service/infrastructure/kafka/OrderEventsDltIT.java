package com.orderplatform.payment_service.infrastructure.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentStatus;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OrderEventsDltIT {

	private static final int TOPIC_PARTITIONS = 3;
	private static final String SOURCE_TOPIC = "order.events.dlt-it-" + UUID.randomUUID();
	private static final String DLT_TOPIC = "order.events.dlt";
	private static final String TEST_GROUP_ID = "payment-service-dlt-it-" + UUID.randomUUID();
	private static final String FIXTURE_PATH = "/fixtures/order-created.v1.valid.json";
	private static final String VALID_FIXTURE_JSON = loadFixture(FIXTURE_PATH);
	private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(15);

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Autowired
	private KafkaAdmin kafkaAdmin;

	@Autowired
	private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

	@Autowired
	private KafkaTemplate<Object, Object> kafkaTemplate;

	@Autowired
	private PaymentRepository paymentRepository;

	@Autowired
	private ProcessedEventRepository processedEventRepository;

	@Autowired
	private JdbcClient jdbcClient;

	@MockitoSpyBean
	private PaymentGateway paymentGateway;

	@MockitoSpyBean
	private OrderCreatedEventV1ContractValidator contractValidator;

	private ConcurrentMessageListenerContainer<?, ?> listenerContainer;

	@DynamicPropertySource
	static void configureIsolatedTopicsAndFastRetry(DynamicPropertyRegistry registry) {
		registry.add("payment.kafka.order-events-topic", () -> SOURCE_TOPIC);
		registry.add("payment.kafka.consumer.enabled", () -> true);
		registry.add("spring.kafka.consumer.group-id", () -> TEST_GROUP_ID);
		registry.add("payment.kafka.retry.initial-interval", () -> "50ms");
		registry.add("payment.kafka.retry.max-interval", () -> "100ms");
	}

	@BeforeAll
	void createTopicsAndStartListener() throws Exception {
		ensureSourceTopicExistsWithThreePartitions(SOURCE_TOPIC);
		assertDltTopicHasThreePartitions();

		var container = kafkaListenerEndpointRegistry.getListenerContainer(OrderEventsKafkaConsumer.LISTENER_ID);
		assertThat(container).isInstanceOf(ConcurrentMessageListenerContainer.class);
		listenerContainer = (ConcurrentMessageListenerContainer<?, ?>) container;
		listenerContainer.start();
		ContainerTestUtils.waitForAssignment(listenerContainer, TOPIC_PARTITIONS);
	}

	@AfterAll
	void stopListener() {
		if (listenerContainer != null && listenerContainer.isRunning()) {
			listenerContainer.stop();
		}
	}

	@BeforeEach
	void resetState() {
		jdbcClient.sql("TRUNCATE TABLE payments, processed_events, outbox_events").update();
		reset(paymentGateway);
		reset(contractValidator);
	}

	@Test
	void routesMalformedUtf8ValueAndKeyPoisonPillsImmediatelyToDltAndContinuesProcessing() throws Exception {
		byte[] invalidValueBytes = new byte[] { (byte) 0xFF, (byte) 0xFE, 0x01 };
		String valuePoisonKey = UUID.randomUUID().toString();
		ProducerRecord<Object, Object> badValueRecord = new ProducerRecord<>(
				SOURCE_TOPIC,
				1,
				valuePoisonKey,
				invalidValueBytes
		);
		kafkaTemplate.send(badValueRecord).get(10, TimeUnit.SECONDS);

		byte[] invalidKeyBytes = new byte[] { (byte) 0xC3, (byte) 0x28 };
		String keyPoisonValue = "{\"poisonKey\":true}";
		ProducerRecord<Object, Object> badKeyRecord = new ProducerRecord<>(
				SOURCE_TOPIC,
				2,
				invalidKeyBytes,
				keyPoisonValue
		);
		kafkaTemplate.send(badKeyRecord).get(10, TimeUnit.SECONDS);

		UUID validOrderId = UUID.randomUUID();
		UUID validEventId = UUID.randomUUID();
		sendOrderCreatedRecord(1, validOrderId, validEventId, buildOrderCreatedJson(validEventId, validOrderId, "PLN", "25.0000"));

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			assertThat(paymentRepository.findByOrderId(validOrderId))
					.isPresent()
					.get()
					.extracting(p -> p.status())
					.isEqualTo(PaymentStatus.SUCCEEDED);
			assertThat(processedEventRepository.existsByEventId(validEventId)).isTrue();
		});

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			List<ConsumerRecord<byte[], byte[]>> dltRecords = readDltRecordsFromSourceTopic();

			ConsumerRecord<byte[], byte[]> badValueDlt = dltRecords.stream()
					.filter(r -> r.partition() == 1
							&& r.key() != null
							&& valuePoisonKey.equals(new String(r.key(), StandardCharsets.UTF_8)))
					.findFirst()
					.orElseThrow(() -> new AssertionError("Expected malformed-value poison pill in DLT partition 1"));
			assertThat(badValueDlt.value()).isEqualTo(invalidValueBytes);
			assertDltHeaders(badValueDlt, 1, DeserializationException.class.getName());

			ConsumerRecord<byte[], byte[]> badKeyDlt = dltRecords.stream()
					.filter(r -> r.partition() == 2
							&& r.value() != null
							&& keyPoisonValue.equals(new String(r.value(), StandardCharsets.UTF_8)))
					.findFirst()
					.orElseThrow(() -> new AssertionError("Expected malformed-key poison pill in DLT partition 2"));
			assertThat(badKeyDlt.key()).isEqualTo(invalidKeyBytes);
			assertDltHeaders(badKeyDlt, 2, DeserializationException.class.getName());
		});

		verify(paymentGateway, times(1)).charge(argThat(cmd -> cmd.orderId().equals(validOrderId)));
		verifyNoMoreInteractions(paymentGateway);
		assertThat(countRows("payments")).isEqualTo(1L);
		assertThat(countRows("processed_events")).isEqualTo(1L);
	}

	@Test
	void routesNonRetryableContractDomainAndUnsupportedCurrencyFailuresImmediatelyToDlt() throws Exception {
		UUID invalidJsonOrderId = UUID.randomUUID();
		UUID invalidJsonEventId = UUID.randomUUID();
		sendOrderCreatedRecord(0, invalidJsonOrderId, invalidJsonEventId, "{not-valid-json");

		UUID nonIsoOrderId = UUID.randomUUID();
		UUID nonIsoEventId = UUID.randomUUID();
		sendOrderCreatedRecord(0, nonIsoOrderId, nonIsoEventId, buildOrderCreatedJson(nonIsoEventId, nonIsoOrderId, "ZZZ", "30.0000"));

		UUID gbpOrderId = UUID.randomUUID();
		UUID gbpEventId = UUID.randomUUID();
		sendOrderCreatedRecord(0, gbpOrderId, gbpEventId, buildOrderCreatedJson(gbpEventId, gbpOrderId, "GBP", "40.0000"));

		UUID validOrderId = UUID.randomUUID();
		UUID validEventId = UUID.randomUUID();
		sendOrderCreatedRecord(0, validOrderId, validEventId, buildOrderCreatedJson(validEventId, validOrderId, "EUR", "55.0000"));

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			assertThat(paymentRepository.existsByOrderId(validOrderId)).isTrue();
			assertThat(processedEventRepository.existsByEventId(validEventId)).isTrue();
		});

		List<ConsumerRecord<byte[], byte[]>> dltRecords = readDltRecordsFromSourceTopic();

		assertDltRecordPresent(dltRecords, 0, invalidJsonOrderId, InboundEventContractException.class.getName());
		assertDltRecordPresent(dltRecords, 0, nonIsoOrderId, PaymentDomainValidationException.class.getName());
		assertDltRecordPresent(dltRecords, 0, gbpOrderId, UnsupportedCurrencyException.class.getName());

		verify(paymentGateway, times(0)).charge(argThat(cmd -> cmd.orderId().equals(invalidJsonOrderId)));
		verify(paymentGateway, times(0)).charge(argThat(cmd -> cmd.orderId().equals(nonIsoOrderId)));
		verify(paymentGateway, times(1)).charge(argThat(cmd -> cmd.orderId().equals(gbpOrderId)));
		verify(paymentGateway, times(1)).charge(argThat(cmd -> cmd.orderId().equals(validOrderId)));

		assertThat(paymentRepository.existsByOrderId(invalidJsonOrderId)).isFalse();
		assertThat(paymentRepository.existsByOrderId(nonIsoOrderId)).isFalse();
		assertThat(paymentRepository.existsByOrderId(gbpOrderId)).isFalse();
		assertThat(countRows("payments")).isEqualTo(1L);
		assertThat(countRows("processed_events")).isEqualTo(1L);
	}

	@Test
	void routesDuplicateRequiredHeadersToDltWithoutRetriesOrDatabaseWrites() throws Exception {
		List<String> requiredHeaders = List.of(
				OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID,
				OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION
		);
		List<UUID> orderIds = new ArrayList<>();

		for (String requiredHeader : requiredHeaders) {
			UUID orderId = UUID.randomUUID();
			UUID eventId = UUID.randomUUID();
			orderIds.add(orderId);
			sendOrderCreatedRecord(
					0,
					orderId,
					eventId,
					buildOrderCreatedJson(eventId, orderId, "EUR", "55.0000"),
					requiredHeader
			);
		}

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			List<ConsumerRecord<byte[], byte[]>> dltRecords = readDltRecordsFromSourceTopic();
			List<ConsumerRecord<byte[], byte[]>> testDltRecords = dltRecords.stream()
					.filter(record -> orderIds.stream().anyMatch(orderId -> orderId.toString()
							.equals(new String(record.key(), StandardCharsets.UTF_8))))
					.toList();
			assertThat(testDltRecords).hasSize(requiredHeaders.size());
			for (UUID orderId : orderIds) {
				assertDltRecordPresent(testDltRecords, 0, orderId, InboundEventContractException.class.getName());
			}
		});

		verify(contractValidator, times(requiredHeaders.size())).validateAndMap(any(), any(), any());
		verifyNoMoreInteractions(contractValidator);
		verifyNoMoreInteractions(paymentGateway);
		assertThat(countRows("payments")).isZero();
		assertThat(countRows("processed_events")).isZero();
		assertThat(countRows("outbox_events")).isZero();
	}

	@Test
	void retriesTransientProviderFailureExactConfiguredCountThenRoutesToDltWithoutCorruptingDb() throws Exception {
		UUID transientOrderId = UUID.randomUUID();
		UUID transientEventId = UUID.randomUUID();
		sendOrderCreatedRecord(
				2,
				transientOrderId,
				transientEventId,
				buildOrderCreatedJson(transientEventId, transientOrderId, "EUR", "50.0053")
		);

		UUID validOrderId = UUID.randomUUID();
		UUID validEventId = UUID.randomUUID();
		sendOrderCreatedRecord(
				2,
				validOrderId,
				validEventId,
				buildOrderCreatedJson(validEventId, validOrderId, "PLN", "60.0000")
		);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			assertThat(paymentRepository.existsByOrderId(validOrderId)).isTrue();
			assertThat(processedEventRepository.existsByEventId(validEventId)).isTrue();
		});

		// 1 initial attempt + 2 retries = 3 total provider calls
		verify(paymentGateway, times(3)).charge(argThat((PaymentChargeCommand cmd) -> cmd.orderId().equals(transientOrderId)));
		verify(paymentGateway, times(1)).charge(argThat((PaymentChargeCommand cmd) -> cmd.orderId().equals(validOrderId)));

		List<ConsumerRecord<byte[], byte[]>> dltRecords = readDltRecordsFromSourceTopic();
		assertDltRecordPresent(dltRecords, 2, transientOrderId, TransientPaymentProviderException.class.getName());

		assertThat(paymentRepository.existsByOrderId(transientOrderId)).isFalse();
		assertThat(processedEventRepository.existsByEventId(transientEventId)).isFalse();
		assertThat(countRows("payments")).isEqualTo(1L);
		assertThat(countRows("processed_events")).isEqualTo(1L);
	}

	private void ensureSourceTopicExistsWithThreePartitions(String topicName) throws Exception {
		try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			try {
				adminClient.createTopics(List.of(new NewTopic(topicName, TOPIC_PARTITIONS, (short) 1)))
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

	private void assertDltTopicHasThreePartitions() throws Exception {
		try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			var description = adminClient.describeTopics(List.of(DLT_TOPIC))
					.allTopicNames()
					.get(15, TimeUnit.SECONDS)
					.get(DLT_TOPIC);
			assertThat(description.partitions()).hasSize(TOPIC_PARTITIONS);
		}
	}

	private void sendOrderCreatedRecord(int partition, UUID orderId, UUID eventId, String jsonPayload) throws Exception {
		sendOrderCreatedRecord(partition, orderId, eventId, jsonPayload, null);
	}

	private void sendOrderCreatedRecord(
			int partition,
			UUID orderId,
			UUID eventId,
			String jsonPayload,
			String duplicatedHeaderName
	) throws Exception {
		ProducerRecord<Object, Object> record = new ProducerRecord<>(
				SOURCE_TOPIC,
				partition,
				orderId.toString(),
				jsonPayload
		);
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
		if (duplicatedHeaderName != null) {
			record.headers().add(new RecordHeader(
					duplicatedHeaderName,
					requiredHeaderValue(duplicatedHeaderName, eventId).getBytes(StandardCharsets.UTF_8)
			));
		}
		kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
	}

	private static String requiredHeaderValue(String headerName, UUID eventId) {
		return switch (headerName) {
			case OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID -> eventId.toString();
			case OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE ->
					OrderCreatedEventV1ContractValidator.EVENT_TYPE_ORDER_CREATED;
			case OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION ->
					OrderCreatedEventV1ContractValidator.SUPPORTED_SCHEMA_VERSION_HEADER;
			default -> throw new IllegalArgumentException("Unsupported required header: " + headerName);
		};
	}

	private List<ConsumerRecord<byte[], byte[]>> readDltRecordsFromSourceTopic() {
		Map<String, Object> props = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, TestcontainersConfiguration.kafkaContainer().getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "dlt-verifier-" + UUID.randomUUID(),
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName()
		);

		List<TopicPartition> partitions = List.of(
				new TopicPartition(DLT_TOPIC, 0),
				new TopicPartition(DLT_TOPIC, 1),
				new TopicPartition(DLT_TOPIC, 2)
		);

		List<ConsumerRecord<byte[], byte[]>> matched = new ArrayList<>();
		try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
			consumer.assign(partitions);
			consumer.seekToBeginning(partitions);

			Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
			Instant deadline = Instant.now().plusSeconds(10);
			while (Instant.now().isBefore(deadline)) {
				boolean caughtUp = true;
				for (TopicPartition tp : partitions) {
					if (consumer.position(tp) < endOffsets.getOrDefault(tp, 0L)) {
						caughtUp = false;
						break;
					}
				}
				if (caughtUp) {
					break;
				}
				ConsumerRecords<byte[], byte[]> polled = consumer.poll(Duration.ofMillis(100));
				for (ConsumerRecord<byte[], byte[]> record : polled) {
					Header origTopic = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
					if (origTopic != null
							&& SOURCE_TOPIC.equals(new String(origTopic.value(), StandardCharsets.UTF_8))) {
						matched.add(record);
					}
				}
			}
		}
		return matched;
	}

	private void assertDltRecordPresent(
			List<ConsumerRecord<byte[], byte[]>> dltRecords,
			int expectedPartition,
			UUID expectedKeyOrderId,
			String expectedExceptionFqcn
	) {
		String expectedKey = expectedKeyOrderId.toString();
		ConsumerRecord<byte[], byte[]> match = dltRecords.stream()
				.filter(r -> r.partition() == expectedPartition
						&& r.key() != null
						&& expectedKey.equals(new String(r.key(), StandardCharsets.UTF_8)))
				.findFirst()
				.orElseThrow(() -> new AssertionError(
						"Expected DLT record for orderId=" + expectedKey + " on partition " + expectedPartition
				));
		assertDltHeaders(match, expectedPartition, expectedExceptionFqcn);
	}

	private void assertDltHeaders(
			ConsumerRecord<byte[], byte[]> dltRecord,
			int expectedOriginalPartition,
			String expectedExceptionFqcn
	) {
		assertThat(dltRecord.topic()).isEqualTo(DLT_TOPIC);
		assertThat(dltRecord.partition()).isEqualTo(expectedOriginalPartition);

		Header originalTopic = dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
		assertThat(originalTopic).isNotNull();
		assertThat(new String(originalTopic.value(), StandardCharsets.UTF_8)).isEqualTo(SOURCE_TOPIC);

		Header originalPartition = dltRecord.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION);
		assertThat(originalPartition).isNotNull();
		assertThat(ByteBuffer.wrap(originalPartition.value()).getInt()).isEqualTo(expectedOriginalPartition);

		Header exceptionFqcn = dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN);
		Header exceptionCauseFqcn = dltRecord.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);
		String actualFqcn = (exceptionFqcn != null) ? new String(exceptionFqcn.value(), StandardCharsets.UTF_8) : "";
		String actualCauseFqcn = (exceptionCauseFqcn != null)
				? new String(exceptionCauseFqcn.value(), StandardCharsets.UTF_8)
				: "";
		assertThat(actualFqcn.equals(expectedExceptionFqcn) || actualCauseFqcn.equals(expectedExceptionFqcn))
				.as("Expected DLT exception FQCN '%s' in fqcn='%s' or causeFqcn='%s'",
						expectedExceptionFqcn, actualFqcn, actualCauseFqcn)
				.isTrue();
	}

	private long countRows(String tableName) {
		return jdbcClient.sql("SELECT COUNT(*) FROM " + tableName)
				.query(Long.class)
				.single();
	}

	private String buildOrderCreatedJson(UUID eventId, UUID orderId, String currency, String totalAmount) {
		ObjectNode root = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		root.put("eventId", eventId.toString());
		root.put("aggregateId", orderId.toString());
		ObjectNode payload = (ObjectNode) root.get("payload");
		payload.put("orderId", orderId.toString());
		payload.put("currency", currency);
		payload.put("totalAmount", totalAmount);
		return jsonMapper.writeValueAsString(root);
	}

	private static String loadFixture(String classpathPath) {
		try (InputStream stream = OrderEventsDltIT.class.getResourceAsStream(classpathPath)) {
			if (stream == null) {
				throw new IllegalStateException("Fixture not found on classpath: " + classpathPath);
			}
			return new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
		}
		catch (IOException ex) {
			throw new IllegalStateException("Failed to read fixture: " + classpathPath, ex);
		}
	}

}
