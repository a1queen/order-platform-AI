package com.orderplatform.payment_service.infrastructure.outbox;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class PaymentOutboxPublisherIT {

	private static final Instant NOW = Instant.parse("2026-06-01T12:00:00.123456Z");
	private static final UUID AGGREGATE_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final String TOPIC = "payment.events";
	private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();
	private record PendingPollIndex(String indexName, List<String> keyColumns, boolean valid, String predicate) { }

	@Autowired
	private OutboxStore outboxStore;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private PaymentRepository paymentRepository;

	@Autowired
	private OutboxEventSender eventSender;

	@Autowired
	private OutboxProperties outboxProperties;

	@Autowired
	private OutboxRetryPolicy outboxRetryPolicy;

	@Autowired
	private KafkaAdmin kafkaAdmin;

	@Autowired
	private Environment environment;

	@BeforeEach
	void clearOutbox() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events").update();
	}

	@Test
	void pendingPollIndexMatchesContractColumnsAndPredicate() {
		List<PendingPollIndex> indexes = jdbcClient.sql("""
				SELECT index_relation.relname AS index_name,
				       (
				           SELECT array_agg(attribute.attname ORDER BY key_column.ordinality)
				           FROM unnest(index_metadata.indkey::int2[]) WITH ORDINALITY
				               AS key_column(attnum, ordinality)
				           JOIN pg_attribute attribute
				               ON attribute.attrelid = table_relation.oid
				              AND attribute.attnum = key_column.attnum
				           WHERE key_column.ordinality <= index_metadata.indnkeyatts
				       ) AS key_columns,
				       index_metadata.indisvalid AS is_valid,
				       pg_get_expr(index_metadata.indpred, index_metadata.indrelid) AS predicate
				FROM pg_index index_metadata
				JOIN pg_class table_relation ON table_relation.oid = index_metadata.indrelid
				JOIN pg_namespace table_namespace ON table_namespace.oid = table_relation.relnamespace
				JOIN pg_class index_relation ON index_relation.oid = index_metadata.indexrelid
				WHERE table_namespace.nspname = current_schema()
				  AND table_relation.relname = 'outbox_events'
				ORDER BY index_relation.relname
				""")
				.query((resultSet, rowNumber) -> new PendingPollIndex(
						resultSet.getString("index_name"),
						List.of((String[]) resultSet.getArray("key_columns").getArray()),
						resultSet.getBoolean("is_valid"),
						resultSet.getString("predicate")
				))
				.list();

		assertThat(indexes)
				.filteredOn(index -> index.predicate() != null
						&& "status='PENDING'".equals(normalizePredicate(index.predicate())))
				.singleElement()
				.satisfies(index -> {
					assertThat(index.indexName()).isEqualTo("idx_outbox_events_pending_poll");
					assertThat(index.keyColumns()).containsExactly("next_attempt_at", "created_at", "id");
					assertThat(index.valid()).isTrue();
					assertThat(normalizePredicate(index.predicate())).isEqualTo("status='PENDING'");
				});
	}

	private static String normalizePredicate(String predicate) {
		return predicate.replaceAll("::[a-zA-Z ]+", "")
				.replace("(", "")
				.replace(")", "")
				.replaceAll("\\s+", "");
	}

	@Test
	void claimsDueRowsInNextAttemptCreatedAndIdOrderAndPersistsMicrosecondLease() {
		Instant firstDue = NOW.minusSeconds(30);
		Instant secondDue = NOW.minusSeconds(30);
		Instant thirdDue = NOW.minusSeconds(20);
		Instant firstCreated = NOW.minusSeconds(10);
		Instant secondCreated = firstCreated;
		UUID firstId = UUID.fromString("00000000-0000-0000-0000-000000000001");
		UUID secondId = UUID.fromString("00000000-0000-0000-0000-000000000002");
		UUID thirdId = UUID.fromString("00000000-0000-0000-0000-000000000003");
		UUID futureId = UUID.fromString("00000000-0000-0000-0000-000000000004");
		insertPending(firstId, firstDue, firstCreated);
		insertPending(secondId, secondDue, secondCreated);
		insertPending(thirdId, thirdDue, NOW.minusSeconds(5));
		insertPending(futureId, NOW.plusSeconds(1), NOW.minusSeconds(20));

		Instant requestedLease = NOW.plusSeconds(30).plusNanos(987);
		Instant expectedLease = requestedLease.truncatedTo(ChronoUnit.MICROS);
		List<ClaimedOutboxEvent> claimed = outboxStore.claimNextBatch(4, NOW.plusNanos(789), requestedLease);

		assertThat(claimed).extracting(ClaimedOutboxEvent::id).containsExactly(firstId, secondId, thirdId);
		assertThat(claimed).allSatisfy(event -> assertThat(event.claimedUntil()).isEqualTo(expectedLease));
		assertThat(nextAttemptAt(firstId)).isEqualTo(expectedLease);
		assertThat(nextAttemptAt(secondId)).isEqualTo(expectedLease);
		assertThat(nextAttemptAt(thirdId)).isEqualTo(expectedLease);
		assertThat(nextAttemptAt(futureId)).isEqualTo(NOW.plusSeconds(1).truncatedTo(ChronoUnit.MICROS));
	}

	@Test
	void concurrentWorkersClaimDisjointRows() throws Exception {
		int workers = 8;
		int rows = workers * 2;
		for (int index = 0; index < rows; index++) {
			insertPending(UUID.randomUUID(), NOW.minusSeconds(5), NOW.minusSeconds(1));
		}
		CountDownLatch ready = new CountDownLatch(workers);
		CountDownLatch start = new CountDownLatch(1);
		ExecutorService executor = Executors.newFixedThreadPool(workers);
		try {
			List<Future<List<ClaimedOutboxEvent>>> results = new ArrayList<>();
			for (int index = 0; index < workers; index++) {
				results.add(executor.submit(() -> {
					ready.countDown();
					if (!start.await(5, TimeUnit.SECONDS)) {
						throw new IllegalStateException("worker start timed out");
					}
					return outboxStore.claimNextBatch(2, NOW, NOW.plusSeconds(30));
				}));
			}
			assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
			start.countDown();
			List<UUID> claimedIds = results.stream()
					.flatMap(result -> {
						try {
							return result.get(10, TimeUnit.SECONDS).stream();
						}
						catch (Exception failure) {
							throw new AssertionError("worker claim failed", failure);
						}
					})
					.map(ClaimedOutboxEvent::id)
					.toList();
			assertThat(claimedIds).hasSize(rows).doesNotHaveDuplicates();
		}
		finally {
			executor.shutdownNow();
		}
	}

	@Test
	void expiredLeaseCanBeReclaimedAndStaleWorkerCannotPersistOutcome() {
		UUID id = UUID.randomUUID();
		insertPending(id, NOW.minusSeconds(1), NOW.minusSeconds(1));
		ClaimedOutboxEvent firstClaim = outboxStore.claimNextBatch(1, NOW, NOW.plusSeconds(10)).get(0);
		ClaimedOutboxEvent secondClaim = outboxStore.claimNextBatch(
				1,
				firstClaim.claimedUntil(),
				firstClaim.claimedUntil().plusSeconds(10)
		).get(0);

		assertThat(outboxStore.markPublished(id, firstClaim.claimedUntil(), NOW)).isFalse();
		assertThat(outboxStore.markPublished(id, secondClaim.claimedUntil(), NOW.plusNanos(321))).isTrue();
		assertThat(outboxStore.markRetry(id, secondClaim.claimedUntil(), 1, NOW.plusSeconds(20), "SEND_FAILED"))
				.isFalse();
		assertThat(status(id)).isEqualTo("PUBLISHED");
		assertThat(publishedAt(id)).isEqualTo(NOW);
	}

	@Test
	void retryAndTerminalFailureUseFencedEntityTransitions() {
		UUID id = UUID.randomUUID();
		insertPending(id, NOW.minusSeconds(1), NOW.minusSeconds(1));
		ClaimedOutboxEvent firstClaim = outboxStore.claimNextBatch(1, NOW, NOW.plusSeconds(10)).get(0);
		Instant retryAt = NOW.plusSeconds(20).plusNanos(987);

		assertThat(outboxStore.markRetry(
				id,
				firstClaim.claimedUntil(),
				1,
				retryAt,
				"SEND_FAILED"
		)).isTrue();
		assertThat(retryCount(id)).isEqualTo(1);
		assertThat(lastError(id)).isEqualTo("SEND_FAILED");

		ClaimedOutboxEvent retryClaim = outboxStore.claimNextBatch(
				1,
				retryAt.plusSeconds(1),
				retryAt.plusSeconds(11)
		).get(0);
		assertThat(outboxStore.markFailed(id, retryClaim.claimedUntil(), 2, "ACK_TIMEOUT")).isTrue();
		assertThat(status(id)).isEqualTo("FAILED");
		assertThat(retryCount(id)).isEqualTo(2);
		assertThat(lastError(id)).isEqualTo("ACK_TIMEOUT");
	}

	@Test
	void provisionsPaymentTopicAndUsesDurableProducerDefaults() throws Exception {
		try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
			var description = adminClient.describeTopics(List.of(TOPIC))
					.allTopicNames()
					.get(10, TimeUnit.SECONDS)
					.get(TOPIC);
			assertThat(description.partitions()).hasSize(3);
			assertThat(description.partitions()).allSatisfy(partition -> assertThat(partition.replicas()).hasSize(1));
		}

		assertThat(outboxProperties.schedulingEnabled()).isFalse();
		assertThat(environment.getProperty("spring.kafka.producer.acks")).isEqualTo("all");
		assertThat(environment.getProperty("spring.kafka.producer.properties[enable.idempotence]")).isEqualTo("true");
		assertThat(environment.getProperty("spring.kafka.producer.properties[linger.ms]")).isEqualTo("5");
		assertThat(environment.getProperty("spring.kafka.producer.properties[max.block.ms]")).isEqualTo("3000");
	}

	@Test
	void publishesPersistedJsonWithContractHeadersAndRecoversAfterTransientFailure() throws Exception {
		UUID orderId = UUID.randomUUID();
		persistSucceededPayment(orderId);
		PersistedOutboxEvent pending = outboxEvent(orderId);
		assertThat(pending.status()).isEqualTo("PENDING");
		assertThat(pending.aggregateId()).isEqualTo(orderId);

		try (KafkaConsumer<String, String> consumer = assignedConsumer()) {
			AtomicInteger attempts = new AtomicInteger();
			OutboxEventSender failOnceThenSend = message -> {
				if (attempts.getAndIncrement() == 0) {
					throw new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED);
				}
				eventSender.send(message);
			};
			new OutboxPoller(
					outboxStore,
					failOnceThenSend,
					outboxRetryPolicy,
					outboxProperties,
					Clock.fixed(NOW, ZoneOffset.UTC)
			).pollOnce();

			PersistedOutboxEvent retried = outboxEvent(orderId);
			Instant expectedRetryAt = NOW.plusSeconds(1);
			assertThat(retried.status()).isEqualTo("PENDING");
			assertThat(retried.retryCount()).isEqualTo(1);
			assertThat(retried.nextAttemptAt()).isEqualTo(expectedRetryAt);
			assertThat(retried.lastError()).isEqualTo("SEND_FAILED");

			new OutboxPoller(
					outboxStore,
					failOnceThenSend,
					outboxRetryPolicy,
					outboxProperties,
					Clock.fixed(expectedRetryAt.plusSeconds(1), ZoneOffset.UTC)
			).pollOnce();

			PersistedOutboxEvent published = outboxEvent(orderId);
			assertThat(published.status()).isEqualTo("PUBLISHED");
			assertThat(published.retryCount()).isEqualTo(1);
			assertThat(published.publishedAt()).isEqualTo(expectedRetryAt.plusSeconds(1));
			assertThat(published.lastError()).isNull();
			assertThat(outboxStore.markPublished(
					published.id(),
					published.nextAttemptAt(),
					published.publishedAt()
			)).isFalse();

			ConsumerRecord<String, String> record = awaitRecord(consumer, orderId.toString());
			assertThat(record.topic()).isEqualTo(TOPIC);
			assertThat(record.key()).isEqualTo(orderId.toString());
			assertThat(record.value()).isEqualTo(pending.payload());
			assertHeader(record, KafkaOutboxEventSender.HEADER_EVENT_ID, pending.id().toString());
			assertHeader(record, KafkaOutboxEventSender.HEADER_EVENT_TYPE, pending.eventType());
			assertHeader(record, KafkaOutboxEventSender.HEADER_SCHEMA_VERSION, Integer.toString(pending.schemaVersion()));
			assertThat(record.headers().toArray()).hasSize(3);

			JsonNode envelope = JSON_MAPPER.readTree(record.value());
			assertThat(envelope.get("eventId").asString()).isEqualTo(pending.id().toString());
			assertThat(envelope.get("eventType").asString()).isEqualTo(pending.eventType());
			assertThat(envelope.get("schemaVersion").asInt()).isEqualTo(pending.schemaVersion());
			assertThat(envelope.get("aggregateId").asString()).isEqualTo(orderId.toString());
		}
	}

	@Test
	void retryExhaustionPersistsSixthFailureCountAndSafeError() {
		UUID orderId = UUID.randomUUID();
		persistSucceededPayment(orderId);
		Instant attemptAt = NOW;
		OutboxEventSender alwaysFail = message -> {
			throw new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED);
		};

		for (int failedAttempt = 1; failedAttempt <= 6; failedAttempt++) {
			new OutboxPoller(
					outboxStore,
					alwaysFail,
					outboxRetryPolicy,
					outboxProperties,
					Clock.fixed(attemptAt, ZoneOffset.UTC)
			).pollOnce();
			PersistedOutboxEvent event = outboxEvent(orderId);
			if (failedAttempt < 6) {
				assertThat(event.status()).isEqualTo("PENDING");
				assertThat(event.retryCount()).isEqualTo(failedAttempt);
				assertThat(event.lastError()).isEqualTo("SEND_FAILED");
				attemptAt = event.nextAttemptAt();
			}
		}

		PersistedOutboxEvent failed = outboxEvent(orderId);
		assertThat(failed.status()).isEqualTo("FAILED");
		assertThat(failed.retryCount()).isEqualTo(6);
		assertThat(failed.lastError()).isEqualTo("SEND_FAILED").hasSizeLessThanOrEqualTo(1024);
		assertThat(failed.lastError()).doesNotContain("987.6543", "EUR", failed.payload());
	}

	private void insertPending(UUID id, Instant nextAttemptAt, Instant createdAt) {
		jdbcClient.sql("""
				INSERT INTO outbox_events (
				    id, aggregate_type, aggregate_id, event_type, schema_version, payload,
				    status, retry_count, next_attempt_at, created_at
				) VALUES (
				    :id, 'Payment', :aggregateId, 'payment.succeeded', 1, CAST(:payload AS jsonb),
				    'PENDING', 0, :nextAttemptAt, :createdAt
				)
				""")
				.param("id", id)
				.param("aggregateId", AGGREGATE_ID)
				.param("payload", "{}")
				.param("nextAttemptAt", utc(nextAttemptAt.truncatedTo(ChronoUnit.MICROS)))
				.param("createdAt", utc(createdAt.truncatedTo(ChronoUnit.MICROS)))
				.update();
	}

	private void persistSucceededPayment(UUID orderId) {
		Payment payment = Payment.succeeded(
				UUID.randomUUID(),
				orderId,
				Money.of(new BigDecimal("987.6543"), "EUR"),
				new PaymentChargeResult(PaymentProvider.of("STRIPE_CARD"), "safe-it-reference"),
				NOW
		);
		ProcessedEvent processedEvent = ProcessedEvent.orderCreated(UUID.randomUUID(), orderId, NOW);
		paymentRepository.insertWithProcessedEvent(payment, processedEvent);
		jdbcClient.sql("UPDATE outbox_events SET next_attempt_at = :nextAttemptAt WHERE aggregate_id = :orderId")
				.param("nextAttemptAt", utc(NOW))
				.param("orderId", orderId)
				.update();
	}

	private PersistedOutboxEvent outboxEvent(UUID orderId) {
		return jdbcClient.sql("""
				SELECT id, aggregate_id, event_type, schema_version, payload::text AS payload,
				       status, retry_count, next_attempt_at, published_at, last_error
				FROM outbox_events
				WHERE aggregate_id = :orderId
				""")
				.param("orderId", orderId)
				.query((rs, rowNum) -> new PersistedOutboxEvent(
						rs.getObject("id", UUID.class),
						rs.getObject("aggregate_id", UUID.class),
						rs.getString("event_type"),
						rs.getInt("schema_version"),
						rs.getString("payload"),
						rs.getString("status"),
						rs.getInt("retry_count"),
						rs.getObject("next_attempt_at", OffsetDateTime.class).toInstant(),
						rs.getObject("published_at", OffsetDateTime.class) == null
								? null
								: rs.getObject("published_at", OffsetDateTime.class).toInstant(),
						rs.getString("last_error")
				))
				.single();
	}

	private KafkaConsumer<String, String> assignedConsumer() {
		Properties consumerProperties = new Properties();
		consumerProperties.put(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
				TestcontainersConfiguration.kafkaContainer().getBootstrapServers()
		);
		consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-outbox-it-" + UUID.randomUUID());
		consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
		consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
		consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties);
		consumer.subscribe(List.of(TOPIC));
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
			consumer.poll(Duration.ofMillis(100));
		}
		assertThat(consumer.assignment()).isNotEmpty();
		consumer.assignment().forEach(consumer::position);
		return consumer;
	}

	private ConsumerRecord<String, String> awaitRecord(KafkaConsumer<String, String> consumer, String expectedKey) {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (System.nanoTime() < deadline) {
			for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(100))) {
				if (expectedKey.equals(record.key())) {
					return record;
				}
			}
		}
		throw new AssertionError("Expected payment event record for aggregateId=" + expectedKey);
	}

	private static void assertHeader(ConsumerRecord<String, String> record, String name, String expected) {
		List<Header> headers = new ArrayList<>();
		record.headers().headers(name).forEach(headers::add);
		assertThat(headers).hasSize(1);
		assertThat(headers.get(0).value()).isEqualTo(expected.getBytes(StandardCharsets.UTF_8));
	}

	private Instant nextAttemptAt(UUID id) {
		return jdbcClient.sql("SELECT next_attempt_at FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query((rs, rowNum) -> rs.getObject("next_attempt_at", OffsetDateTime.class))
				.single()
				.toInstant();
	}

	private String status(UUID id) {
		return jdbcClient.sql("SELECT status FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query(String.class)
				.single();
	}

	private int retryCount(UUID id) {
		return jdbcClient.sql("SELECT retry_count FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query(Integer.class)
				.single();
	}

	private String lastError(UUID id) {
		return jdbcClient.sql("SELECT last_error FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query(String.class)
				.single();
	}

	private Instant publishedAt(UUID id) {
		return jdbcClient.sql("SELECT published_at FROM outbox_events WHERE id = :id")
				.param("id", id)
				.query((rs, rowNum) -> rs.getObject("published_at", OffsetDateTime.class))
				.single()
				.toInstant();
	}

	private static OffsetDateTime utc(Instant instant) {
		return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

	private record PersistedOutboxEvent(
			UUID id,
			UUID aggregateId,
			String eventType,
			int schemaVersion,
			String payload,
			String status,
			int retryCount,
			Instant nextAttemptAt,
			Instant publishedAt,
			String lastError
	) {
	}

}