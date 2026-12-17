package com.orderplatform.payment_service.infrastructure.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PaymentStatus;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.internals.RecordHeader;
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
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.reset;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OrderEventsKafkaConsumerIT {

	private static final String TOPIC = "order.events";
	private static final int TOPIC_PARTITIONS = 3;
	private static final String TEST_GROUP_ID = "payment-service-it-" + UUID.randomUUID();
	private static final String FIXTURE_PATH = "/fixtures/order-created.v1.valid.json";
	private static final UUID FIXTURE_EVENT_ID = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
	private static final UUID FIXTURE_ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final String VALID_FIXTURE_JSON = loadFixture(FIXTURE_PATH);
	private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(15);

	private final JsonMapper jsonMapper = JsonMapper.builder().build();
	private final List<Boolean> transactionActiveDuringCharge = new CopyOnWriteArrayList<>();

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

	private ConcurrentMessageListenerContainer<?, ?> listenerContainer;

	@DynamicPropertySource
	static void overrideConsumerGroupId(DynamicPropertyRegistry registry) {
		registry.add("payment.kafka.consumer.enabled", () -> true);
		registry.add("spring.kafka.consumer.group-id", () -> TEST_GROUP_ID);
	}

	@BeforeAll
	void createTopicAndStartListener() throws Exception {
		ensureTopicExistsWithThreePartitions();

		var container = kafkaListenerEndpointRegistry.getListenerContainer(OrderEventsKafkaConsumer.LISTENER_ID);
		assertThat(container)
				.as("Expected registered listener container '%s'", OrderEventsKafkaConsumer.LISTENER_ID)
				.isInstanceOf(ConcurrentMessageListenerContainer.class);
		listenerContainer = (ConcurrentMessageListenerContainer<?, ?>) container;
		assertThat(listenerContainer.isRunning())
				.as("spring.kafka.listener.auto-startup=false must keep listener stopped until IT starts it")
				.isFalse();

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
	void resetStateAndSpy() {
		jdbcClient.sql("TRUNCATE TABLE payments, processed_events, outbox_events").update();
		transactionActiveDuringCharge.clear();
		reset(paymentGateway);
		doAnswer(invocation -> {
			transactionActiveDuringCharge.add(TransactionSynchronizationManager.isActualTransactionActive());
			return invocation.callRealMethod();
		}).when(paymentGateway).charge(any());
	}

	@Test
	void listenerContainerUsesConfiguredUniqueGroupIdRecordAckModeAndSingleConcurrency() {
		assertThat(listenerContainer.isRunning()).isTrue();
		assertThat(listenerContainer.getGroupId()).isEqualTo(TEST_GROUP_ID);
		assertThat(listenerContainer.getContainerProperties().getGroupId()).isEqualTo(TEST_GROUP_ID);
		assertThat(listenerContainer.getContainerProperties().getAckMode())
				.isEqualTo(ContainerProperties.AckMode.RECORD);
		assertThat(listenerContainer.getConcurrency()).isEqualTo(1);
		assertThat(listenerContainer.getContainerProperties().getShutdownTimeout()).isEqualTo(25_000L);
	}

	@Test
	void consumesRealOrderServiceFixtureAndPlnOrderAtomicallyOutsideDbTransaction() throws Exception {
		sendOrderCreatedRecord(FIXTURE_ORDER_ID, FIXTURE_EVENT_ID, VALID_FIXTURE_JSON);

		UUID plnOrderId = UUID.randomUUID();
		UUID plnEventId = UUID.randomUUID();
		String plnPayload = buildOrderCreatedJson(plnEventId, plnOrderId, "PLN", "149.9900");
		sendOrderCreatedRecord(plnOrderId, plnEventId, plnPayload);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			Optional<Payment> eurPayment = paymentRepository.findByOrderId(FIXTURE_ORDER_ID);
			assertThat(eurPayment).isPresent();
			assertThat(eurPayment.orElseThrow().status()).isEqualTo(PaymentStatus.SUCCEEDED);
			assertThat(eurPayment.orElseThrow().provider()).isEqualTo(PaymentProvider.of("STRIPE_CARD"));
			assertThat(eurPayment.orElseThrow().money().amount()).isEqualByComparingTo(new BigDecimal("21.4999"));
			assertThat(eurPayment.orElseThrow().providerReference()).isNotBlank();
			assertThat(eurPayment.orElseThrow().failureReason()).isNull();
			assertThat(processedEventRepository.existsByEventId(FIXTURE_EVENT_ID)).isTrue();

			Optional<Payment> plnPayment = paymentRepository.findByOrderId(plnOrderId);
			assertThat(plnPayment).isPresent();
			assertThat(plnPayment.orElseThrow().status()).isEqualTo(PaymentStatus.SUCCEEDED);
			assertThat(plnPayment.orElseThrow().provider()).isEqualTo(PaymentProvider.of("BLIK"));
			assertThat(plnPayment.orElseThrow().money().amount()).isEqualByComparingTo(new BigDecimal("149.9900"));
			assertThat(processedEventRepository.existsByEventId(plnEventId)).isTrue();
		});

		assertThat(transactionActiveDuringCharge)
				.as("PaymentGateway.charge must run strictly outside any active DB transaction")
				.hasSize(2)
				.containsOnly(false);
	}

	@Test
	void persistsPermanentProviderDeclineAsFailedPaymentWithProcessedEvent() throws Exception {
		UUID declinedOrderId = UUID.randomUUID();
		UUID declinedEventId = UUID.randomUUID();
		String declinedPayload = buildOrderCreatedJson(declinedEventId, declinedOrderId, "EUR", "42.0042");

		sendOrderCreatedRecord(declinedOrderId, declinedEventId, declinedPayload);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			Optional<Payment> payment = paymentRepository.findByOrderId(declinedOrderId);
			assertThat(payment).isPresent();
			assertThat(payment.orElseThrow().status()).isEqualTo(PaymentStatus.FAILED);
			assertThat(payment.orElseThrow().provider()).isEqualTo(PaymentProvider.of("STRIPE_CARD"));
			assertThat(payment.orElseThrow().providerReference()).isNull();
			assertThat(payment.orElseThrow().failureReason()).isNotBlank();
			assertThat(processedEventRepository.existsByEventId(declinedEventId)).isTrue();
		});

		assertThat(transactionActiveDuringCharge)
				.hasSize(1)
				.containsOnly(false);
	}

	@Test
	void handlesExactRedeliveryAndDuplicateOrderWithDistinctEventIdIdempotently() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID firstEventId = UUID.randomUUID();
		String firstPayload = buildOrderCreatedJson(firstEventId, orderId, "PLN", "75.0000");

		sendOrderCreatedRecord(orderId, firstEventId, firstPayload);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			assertThat(paymentRepository.existsByOrderId(orderId)).isTrue();
			assertThat(processedEventRepository.existsByEventId(firstEventId)).isTrue();
		});

		Payment originalPayment = paymentRepository.findByOrderId(orderId).orElseThrow();

		// 1. Exact redelivery (same eventId + same orderId)
		sendOrderCreatedRecord(orderId, firstEventId, firstPayload);

		// 2. Duplicate orderId with a distinct eventId (same partition key guarantees ordered processing after #1)
		UUID secondEventId = UUID.randomUUID();
		String secondPayload = buildOrderCreatedJson(secondEventId, orderId, "PLN", "75.0000");
		sendOrderCreatedRecord(orderId, secondEventId, secondPayload);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() ->
				assertThat(processedEventRepository.existsByEventId(secondEventId)).isTrue()
		);

		Long paymentCount = jdbcClient.sql("SELECT COUNT(*) FROM payments WHERE order_id = :orderId")
				.param("orderId", orderId)
				.query(Long.class)
				.single();
		Long eventCount = jdbcClient.sql("SELECT COUNT(*) FROM processed_events WHERE order_id = :orderId")
				.param("orderId", orderId)
				.query(Long.class)
				.single();

		assertThat(paymentCount).isEqualTo(1L);
		assertThat(eventCount).isEqualTo(2L);
		assertThat(paymentRepository.findByOrderId(orderId)).contains(originalPayment);
		assertThat(transactionActiveDuringCharge)
				.as("External PaymentGateway.charge must execute exactly once and outside any active DB transaction")
				.hasSize(1)
				.containsOnly(false);
	}

	@Test
	void skipsUnknownEventTypeCleanlyWithoutBlockingSubsequentOrderCreatedEvents() throws Exception {
		UUID sharedPartitionKey = UUID.randomUUID();

		ProducerRecord<Object, Object> unknownRecord = new ProducerRecord<>(
				TOPIC,
				sharedPartitionKey.toString(),
				"{\"eventType\":\"order.cancelled\",\"ignored\":true}"
		);
		unknownRecord.headers().add(new RecordHeader(
				OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				"order.cancelled".getBytes(StandardCharsets.UTF_8)
		));
		kafkaTemplate.send(unknownRecord).get(10, TimeUnit.SECONDS);

		UUID validEventId = UUID.randomUUID();
		String validPayload = buildOrderCreatedJson(validEventId, sharedPartitionKey, "USD", "19.9500");
		sendOrderCreatedRecord(sharedPartitionKey, validEventId, validPayload);

		await().atMost(AWAIT_TIMEOUT).untilAsserted(() -> {
			Optional<Payment> payment = paymentRepository.findByOrderId(sharedPartitionKey);
			assertThat(payment).isPresent();
			assertThat(payment.orElseThrow().status()).isEqualTo(PaymentStatus.SUCCEEDED);
			assertThat(payment.orElseThrow().provider()).isEqualTo(PaymentProvider.of("STRIPE_CARD"));
			assertThat(processedEventRepository.existsByEventId(validEventId)).isTrue();
		});

		Long totalPayments = jdbcClient.sql("SELECT COUNT(*) FROM payments").query(Long.class).single();
		Long totalEvents = jdbcClient.sql("SELECT COUNT(*) FROM processed_events").query(Long.class).single();
		assertThat(totalPayments).isEqualTo(1L);
		assertThat(totalEvents).isEqualTo(1L);
		assertThat(transactionActiveDuringCharge)
				.hasSize(1)
				.containsOnly(false);
	}

	private void ensureTopicExistsWithThreePartitions() throws Exception {
		try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			try {
				adminClient.createTopics(List.of(new NewTopic(TOPIC, TOPIC_PARTITIONS, (short) 1)))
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

	private void sendOrderCreatedRecord(UUID orderId, UUID eventId, String jsonPayload) throws Exception {
		ProducerRecord<Object, Object> record = new ProducerRecord<>(TOPIC, orderId.toString(), jsonPayload);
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
		kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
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
		try (InputStream stream = OrderEventsKafkaConsumerIT.class.getResourceAsStream(classpathPath)) {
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
