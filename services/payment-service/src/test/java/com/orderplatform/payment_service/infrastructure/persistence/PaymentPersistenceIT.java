package com.orderplatform.payment_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.DuplicateOrderPaymentException;
import com.orderplatform.payment_service.application.port.out.DuplicatePaymentPersistenceException;
import com.orderplatform.payment_service.application.port.out.DuplicateProcessedEventException;
import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PaymentStatus;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class PaymentPersistenceIT {

	private static final int CONCURRENCY_THREADS = 8;
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");
	private static final PaymentProvider STRIPE_CARD = PaymentProvider.of("STRIPE_CARD");
	private static final Instant FIXED_TIMESTAMP = Instant.parse("2026-04-12T14:30:00.123456Z");
	private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

	@Autowired
	private PaymentRepository paymentRepository;

	@Autowired
	private ProcessedEventRepository processedEventRepository;

	@Autowired
	private PaymentGateway paymentGateway;

	@Autowired
	private JdbcClient jdbcClient;

	@Autowired
	private PlatformTransactionManager transactionManager;

	@BeforeEach
	void truncateTables() {
		jdbcClient.sql("TRUNCATE TABLE payments, processed_events, outbox_events").update();
	}

	@Test
	void flywayV2SchemaAppliesWithoutRedundantIndexesAndSpringGatewayRoutesCurrencies() {
		Boolean v2Applied = jdbcClient.sql(
				"SELECT EXISTS (SELECT 1 FROM flyway_schema_history WHERE version = '2' AND success = true)"
		).query(Boolean.class).single();
		assertThat(v2Applied).isTrue();

		List<String> indexNames = jdbcClient.sql("""
				SELECT indexname
				FROM pg_indexes
				WHERE schemaname = 'public'
				  AND tablename IN ('payments', 'processed_events')
				ORDER BY indexname
				""")
				.query(String.class)
				.list();
		assertThat(indexNames)
				.containsExactly(
						"idx_processed_events_retention",
						"pk_payments",
						"pk_processed_events",
						"uk_payments_order_id"
				);

		UUID plnOrderId = UUID.randomUUID();
		PaymentChargeResult plnCharge = paymentGateway.charge(
				PaymentChargeCommand.forOrder(plnOrderId, Money.of(new BigDecimal("99.9900"), "PLN"))
		);
		assertThat(plnCharge.provider()).isEqualTo(BLIK);

		PaymentChargeResult eurCharge = paymentGateway.charge(
				PaymentChargeCommand.forOrder(UUID.randomUUID(), Money.of(new BigDecimal("49.5000"), "EUR"))
		);
		assertThat(eurCharge.provider()).isEqualTo(STRIPE_CARD);

		PaymentChargeResult usdCharge = paymentGateway.charge(
				PaymentChargeCommand.forOrder(UUID.randomUUID(), Money.of(new BigDecimal("19.9500"), "USD"))
		);
		assertThat(usdCharge.provider()).isEqualTo(STRIPE_CARD);

		assertThatThrownBy(() -> paymentGateway.charge(
				PaymentChargeCommand.forOrder(UUID.randomUUID(), Money.of(new BigDecimal("30.0000"), "GBP"))
		)).isInstanceOf(UnsupportedCurrencyException.class);
	}

	@Test
	void roundTripsSucceededAndFailedPaymentsAndProcessedEvents() {
		UUID succeededOrderId = UUID.randomUUID();
		UUID succeededEventId = UUID.randomUUID();
		Payment succeeded = Payment.succeeded(
				UUID.randomUUID(),
				succeededOrderId,
				Money.of(new BigDecimal("250.7500"), "PLN"),
				new PaymentChargeResult(BLIK, "sim-blik-roundtrip-ref"),
				FIXED_TIMESTAMP
		);
		ProcessedEvent succeededEvent = ProcessedEvent.orderCreated(
				succeededEventId,
				succeededOrderId,
				FIXED_TIMESTAMP
		);

		paymentRepository.insertWithProcessedEvent(succeeded, succeededEvent);

		assertThat(paymentRepository.existsByOrderId(succeededOrderId)).isTrue();
		assertThat(processedEventRepository.existsByEventId(succeededEventId)).isTrue();
		assertThat(paymentRepository.findByOrderId(succeededOrderId)).contains(succeeded);
		assertOutboxEvent(succeeded, "payment.succeeded");

		UUID failedOrderId = UUID.randomUUID();
		UUID failedEventId = UUID.randomUUID();
		Payment failed = Payment.failed(
				UUID.randomUUID(),
				failedOrderId,
				Money.of(new BigDecimal("89.0042"), "EUR"),
				new PermanentPaymentProviderException(STRIPE_CARD, "Card declined by issuer"),
				FIXED_TIMESTAMP
		);
		ProcessedEvent failedEvent = ProcessedEvent.orderCreated(
				failedEventId,
				failedOrderId,
				FIXED_TIMESTAMP
		);

		paymentRepository.insertWithProcessedEvent(failed, failedEvent);

		Optional<Payment> loadedFailed = paymentRepository.findByOrderId(failedOrderId);
		assertThat(loadedFailed).contains(failed);
		assertThat(loadedFailed.orElseThrow().status()).isEqualTo(PaymentStatus.FAILED);
		assertThat(loadedFailed.orElseThrow().providerReference()).isNull();
		assertThat(loadedFailed.orElseThrow().failureReason()).isEqualTo("Card declined by issuer");
		assertThat(processedEventRepository.existsByEventId(failedEventId)).isTrue();
		assertOutboxEvent(failed, "payment.failed");

		UUID standaloneOrderId = UUID.randomUUID();
		Payment standalonePayment = succeededPayment(UUID.randomUUID(), standaloneOrderId);
		paymentRepository.insert(standalonePayment);
		assertThat(paymentRepository.findByOrderId(standaloneOrderId)).contains(standalonePayment);
	}

	@Test
	void rollsBackProcessedPaymentAndOutboxAfterAllThreeFlushes() {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		Payment payment = succeededPayment(UUID.randomUUID(), orderId);
		ProcessedEvent processedEvent = ProcessedEvent.orderCreated(eventId, orderId, FIXED_TIMESTAMP);
		TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

		transactionTemplate.executeWithoutResult(status -> {
			paymentRepository.insertWithProcessedEvent(payment, processedEvent);
			assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
			assertThat(countProcessedEventsForIds(List.of(eventId))).isEqualTo(1);
			assertThat(countOutboxForOrders(List.of(orderId))).isEqualTo(1);
			status.setRollbackOnly();
		});

		assertThat(countPaymentsForOrders(List.of(orderId))).isZero();
		assertThat(countProcessedEventsForIds(List.of(eventId))).isZero();
		assertThat(countOutboxForOrders(List.of(orderId))).isZero();
	}

	@Test
	void duplicateOrderFailureOnPaymentFlushRollsBackProcessedEventAndWritesNoOutbox() {
		UUID orderId = UUID.randomUUID();
		Payment existingPayment = succeededPayment(UUID.randomUUID(), orderId);
		paymentRepository.insert(existingPayment);

		String sensitiveAmount = "987.6543";
		String sensitiveCurrency = "EUR";
		Payment duplicatePayment = Payment.succeeded(
				UUID.randomUUID(),
				orderId,
				Money.of(new BigDecimal(sensitiveAmount), sensitiveCurrency),
				new PaymentChargeResult(STRIPE_CARD, "sim-duplicate-order-reference"),
				FIXED_TIMESTAMP
		);
		UUID eventId = UUID.randomUUID();
		ProcessedEvent processedEvent = ProcessedEvent.orderCreated(eventId, orderId, FIXED_TIMESTAMP);
		String serializedEnvelope = "{\"amount\":\"" + sensitiveAmount + "\",\"currency\":\""
				+ sensitiveCurrency + "\"}";

		assertThatThrownBy(() -> paymentRepository.insertWithProcessedEvent(duplicatePayment, processedEvent))
				.isInstanceOf(DuplicateOrderPaymentException.class)
				.satisfies(failure -> {
					assertThat(failure.getMessage()).doesNotContain(
							sensitiveAmount,
							sensitiveCurrency,
							serializedEnvelope
					);
					assertThat(failure.getCause()).isNull();
				});

		assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(eventId))).isZero();
		assertThat(countOutboxForOrders(List.of(orderId))).isZero();
	}

	@Test
	void databaseCheckConstraintsRejectInvalidRows() {
		Timestamp createdAt = Timestamp.from(FIXED_TIMESTAMP);
		Timestamp earlierUpdatedAt = Timestamp.from(FIXED_TIMESTAMP.minusSeconds(5));

		// 1. SUCCEEDED without provider_reference
		assertThatThrownBy(() -> insertRawPayment(
				UUID.randomUUID(),
				UUID.randomUUID(),
				new BigDecimal("10.0000"),
				"PLN",
				"BLIK",
				null,
				"SUCCEEDED",
				null,
				createdAt,
				createdAt
		)).isInstanceOf(DataIntegrityViolationException.class);

		// 2. FAILED without failure_reason
		assertThatThrownBy(() -> insertRawPayment(
				UUID.randomUUID(),
				UUID.randomUUID(),
				new BigDecimal("10.0000"),
				"EUR",
				"STRIPE_CARD",
				null,
				"FAILED",
				null,
				createdAt,
				createdAt
		)).isInstanceOf(DataIntegrityViolationException.class);

		// 3. updated_at before created_at
		assertThatThrownBy(() -> insertRawPayment(
				UUID.randomUUID(),
				UUID.randomUUID(),
				new BigDecimal("10.0000"),
				"PLN",
				"BLIK",
				"ref-valid",
				"SUCCEEDED",
				null,
				createdAt,
				earlierUpdatedAt
		)).isInstanceOf(DataIntegrityViolationException.class);

		// 4. invalid status format
		assertThatThrownBy(() -> insertRawPayment(
				UUID.randomUUID(),
				UUID.randomUUID(),
				new BigDecimal("10.0000"),
				"PLN",
				"BLIK",
				"ref-valid",
				"invalid-lowercase-status",
				null,
				createdAt,
				createdAt
		)).isInstanceOf(DataIntegrityViolationException.class);

		// 5. blank event_type in processed_events
		assertThatThrownBy(() -> jdbcClient.sql("""
				INSERT INTO processed_events (event_id, order_id, event_type, processed_at)
				VALUES (:eventId, :orderId, :eventType, :processedAt)
				""")
				.param("eventId", UUID.randomUUID())
				.param("orderId", UUID.randomUUID())
				.param("eventType", "   ")
				.param("processedAt", createdAt)
				.update()
		).isInstanceOf(DataIntegrityViolationException.class);
	}

	@Test
	void sequentialDuplicateScenariosEnforceAtomicRollbackAndSeparateTransactionRecovery() {
		UUID orderId = UUID.randomUUID();
		UUID firstEventId = UUID.randomUUID();
		UUID firstPaymentId = UUID.randomUUID();
		Payment firstPayment = succeededPayment(firstPaymentId, orderId);
		ProcessedEvent firstEvent = ProcessedEvent.orderCreated(firstEventId, orderId, FIXED_TIMESTAMP);

		// Atomic commit
		paymentRepository.insertWithProcessedEvent(firstPayment, firstEvent);
		assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(firstEventId))).isEqualTo(1);
		assertThat(countOutboxForOrders(List.of(orderId))).isEqualTo(1);

		// Exact redelivery (same eventId + same orderId) -> DuplicateProcessedEventException
		Payment redeliveryAttemptPayment = succeededPayment(UUID.randomUUID(), orderId);
		assertThatThrownBy(() -> paymentRepository.insertWithProcessedEvent(redeliveryAttemptPayment, firstEvent))
				.isInstanceOf(DuplicateProcessedEventException.class)
				.satisfies(ex -> assertThat(((DuplicateProcessedEventException) ex).eventId()).isEqualTo(firstEventId));

		assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(firstEventId))).isEqualTo(1);
		assertThat(countOutboxForOrders(List.of(orderId))).isEqualTo(1);

		// Duplicate orderId with a DIFFERENT eventId -> DuplicateOrderPaymentException + full rollback
		UUID secondEventId = UUID.randomUUID();
		Payment duplicateOrderPayment = succeededPayment(UUID.randomUUID(), orderId);
		ProcessedEvent secondEvent = ProcessedEvent.orderCreated(secondEventId, orderId, FIXED_TIMESTAMP);

		assertThatThrownBy(() -> paymentRepository.insertWithProcessedEvent(duplicateOrderPayment, secondEvent))
				.isInstanceOf(DuplicateOrderPaymentException.class)
				.satisfies(ex -> assertThat(((DuplicateOrderPaymentException) ex).orderId()).isEqualTo(orderId));

		// Verify atomic rollback removed the flushed processed_events insert for secondEventId
		assertThat(processedEventRepository.existsByEventId(secondEventId)).isFalse();
		assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(firstEventId, secondEventId))).isEqualTo(1);
		assertThat(countOutboxForOrders(List.of(orderId))).isEqualTo(1);

		// Recovery path: record secondEventId alone in a separate short transaction so it cannot loop forever
		processedEventRepository.insert(secondEvent);
		assertThat(processedEventRepository.existsByEventId(secondEventId)).isTrue();
		assertThat(countPaymentsForOrders(List.of(orderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(firstEventId, secondEventId))).isEqualTo(2);
		assertThat(countOutboxForOrders(List.of(orderId))).isEqualTo(1);

		// Repeating ProcessedEventRepository.insert for secondEventId -> DuplicateProcessedEventException
		assertThatThrownBy(() -> processedEventRepository.insert(secondEvent))
				.isInstanceOf(DuplicateProcessedEventException.class)
				.satisfies(ex -> assertThat(((DuplicateProcessedEventException) ex).eventId()).isEqualTo(secondEventId));

		// Standalone PaymentRepository.insert duplicate orderId -> DuplicateOrderPaymentException
		assertThatThrownBy(() -> paymentRepository.insert(succeededPayment(UUID.randomUUID(), orderId)))
				.isInstanceOf(DuplicateOrderPaymentException.class);

		// Duplicate pk_payments (same payment.id with a distinct orderId & distinct eventId) -> DataIntegrityViolationException
		UUID anotherOrderId = UUID.randomUUID();
		UUID thirdEventId = UUID.randomUUID();
		Payment duplicatePrimaryKeyPayment = succeededPayment(firstPaymentId, anotherOrderId);
		ProcessedEvent thirdEvent = ProcessedEvent.orderCreated(thirdEventId, anotherOrderId, FIXED_TIMESTAMP);

		assertThatThrownBy(() -> paymentRepository.insertWithProcessedEvent(duplicatePrimaryKeyPayment, thirdEvent))
				.isInstanceOf(DataIntegrityViolationException.class)
				.isNotInstanceOf(DuplicatePaymentPersistenceException.class);

		assertThat(paymentRepository.existsByOrderId(anotherOrderId)).isFalse();
		assertThat(processedEventRepository.existsByEventId(thirdEventId)).isFalse();

		assertThatThrownBy(() -> paymentRepository.insert(duplicatePrimaryKeyPayment))
				.isInstanceOf(DataIntegrityViolationException.class)
				.isNotInstanceOf(DuplicatePaymentPersistenceException.class);
	}

	@Test
	void concurrentSameEventIdWithDistinctOrderIdsAllowsSingleWinnerAndNoOrphans() throws Exception {
		UUID sharedEventId = UUID.randomUUID();
		List<UUID> orderIds = new ArrayList<>(CONCURRENCY_THREADS);
		List<Payment> candidatePayments = new ArrayList<>(CONCURRENCY_THREADS);
		List<Callable<AttemptOutcome>> tasks = new ArrayList<>(CONCURRENCY_THREADS);

		for (int i = 0; i < CONCURRENCY_THREADS; i++) {
			UUID orderId = UUID.randomUUID();
			Payment payment = succeededPayment(UUID.randomUUID(), orderId);
			ProcessedEvent event = ProcessedEvent.orderCreated(sharedEventId, orderId, FIXED_TIMESTAMP);
			orderIds.add(orderId);
			candidatePayments.add(payment);
			tasks.add(() -> executeInsertAttempt(payment, event));
		}

		List<AttemptOutcome> outcomes = runConcurrentlyWithBarrier(tasks);

		List<AttemptOutcome> winners = outcomes.stream().filter(AttemptOutcome::succeeded).toList();
		List<AttemptOutcome> losers = outcomes.stream().filter(o -> !o.succeeded()).toList();

		assertThat(winners).hasSize(1);
		assertThat(losers)
				.hasSize(CONCURRENCY_THREADS - 1)
				.allSatisfy(loser -> {
					assertThat(loser.failure()).isInstanceOf(DuplicateProcessedEventException.class);
					assertThat(((DuplicateProcessedEventException) loser.failure()).eventId())
							.isEqualTo(sharedEventId);
				});

		Payment winningPayment = winners.getFirst().payment();
		assertThat(countPaymentsForOrders(orderIds)).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(sharedEventId))).isEqualTo(1);
		assertThat(countOutboxForOrders(orderIds)).isEqualTo(1);
		assertThat(paymentRepository.findByOrderId(winningPayment.orderId())).contains(winningPayment);

		UUID recordedOrderIdForEvent = jdbcClient.sql(
				"SELECT order_id FROM processed_events WHERE event_id = :eventId"
		).param("eventId", sharedEventId).query(UUID.class).single();
		assertThat(recordedOrderIdForEvent).isEqualTo(winningPayment.orderId());

		for (Payment candidate : candidatePayments) {
			if (!candidate.orderId().equals(winningPayment.orderId())) {
				assertThat(paymentRepository.existsByOrderId(candidate.orderId())).isFalse();
			}
		}
	}

	@Test
	void concurrentSameOrderIdWithDistinctEventIdsAllowsSingleWinnerAndRollsBackLoserEvents() throws Exception {
		UUID sharedOrderId = UUID.randomUUID();
		List<UUID> eventIds = new ArrayList<>(CONCURRENCY_THREADS);
		List<Callable<AttemptOutcome>> tasks = new ArrayList<>(CONCURRENCY_THREADS);

		for (int i = 0; i < CONCURRENCY_THREADS; i++) {
			UUID eventId = UUID.randomUUID();
			Payment payment = succeededPayment(UUID.randomUUID(), sharedOrderId);
			ProcessedEvent event = ProcessedEvent.orderCreated(eventId, sharedOrderId, FIXED_TIMESTAMP);
			eventIds.add(eventId);
			tasks.add(() -> executeInsertAttempt(payment, event));
		}

		List<AttemptOutcome> outcomes = runConcurrentlyWithBarrier(tasks);

		List<AttemptOutcome> winners = outcomes.stream().filter(AttemptOutcome::succeeded).toList();
		List<AttemptOutcome> losers = outcomes.stream().filter(o -> !o.succeeded()).toList();

		assertThat(winners).hasSize(1);
		assertThat(losers)
				.hasSize(CONCURRENCY_THREADS - 1)
				.allSatisfy(loser -> {
					assertThat(loser.failure()).isInstanceOf(DuplicateOrderPaymentException.class);
					assertThat(((DuplicateOrderPaymentException) loser.failure()).orderId())
							.isEqualTo(sharedOrderId);
				});

		AttemptOutcome winner = winners.getFirst();
		assertThat(countPaymentsForOrders(List.of(sharedOrderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(eventIds)).isEqualTo(1);
		assertThat(countOutboxForOrders(List.of(sharedOrderId))).isEqualTo(1);
		assertThat(paymentRepository.findByOrderId(sharedOrderId)).contains(winner.payment());
		assertThat(processedEventRepository.existsByEventId(winner.event().eventId())).isTrue();

		for (UUID eventId : eventIds) {
			if (!eventId.equals(winner.event().eventId())) {
				assertThat(processedEventRepository.existsByEventId(eventId)).isFalse();
			}
		}
	}

	@Test
	void concurrentRedeliveryWithSameEventIdAndSameOrderIdAllowsSingleWinnerWithDuplicateProcessedEventLosers()
			throws Exception {
		UUID sharedOrderId = UUID.randomUUID();
		UUID sharedEventId = UUID.randomUUID();
		List<Callable<AttemptOutcome>> tasks = new ArrayList<>(CONCURRENCY_THREADS);

		for (int i = 0; i < CONCURRENCY_THREADS; i++) {
			Payment payment = succeededPayment(UUID.randomUUID(), sharedOrderId);
			ProcessedEvent event = ProcessedEvent.orderCreated(sharedEventId, sharedOrderId, FIXED_TIMESTAMP);
			tasks.add(() -> executeInsertAttempt(payment, event));
		}

		List<AttemptOutcome> outcomes = runConcurrentlyWithBarrier(tasks);

		List<AttemptOutcome> winners = outcomes.stream().filter(AttemptOutcome::succeeded).toList();
		List<AttemptOutcome> losers = outcomes.stream().filter(o -> !o.succeeded()).toList();

		assertThat(winners).hasSize(1);
		assertThat(losers)
				.hasSize(CONCURRENCY_THREADS - 1)
				.allSatisfy(loser -> {
					assertThat(loser.failure()).isInstanceOf(DuplicateProcessedEventException.class);
					assertThat(((DuplicateProcessedEventException) loser.failure()).eventId())
							.isEqualTo(sharedEventId);
				});

		AttemptOutcome winner = winners.getFirst();
		assertThat(countPaymentsForOrders(List.of(sharedOrderId))).isEqualTo(1);
		assertThat(countProcessedEventsForIds(List.of(sharedEventId))).isEqualTo(1);
		assertThat(countOutboxForOrders(List.of(sharedOrderId))).isEqualTo(1);
		assertThat(paymentRepository.findByOrderId(sharedOrderId)).contains(winner.payment());
		assertThat(processedEventRepository.existsByEventId(sharedEventId)).isTrue();
	}

	private AttemptOutcome executeInsertAttempt(Payment payment, ProcessedEvent event) {
		try {
			paymentRepository.insertWithProcessedEvent(payment, event);
			return new AttemptOutcome(payment, event, null);
		}
		catch (RuntimeException ex) {
			return new AttemptOutcome(payment, event, ex);
		}
	}

	private static List<AttemptOutcome> runConcurrentlyWithBarrier(List<Callable<AttemptOutcome>> tasks)
			throws Exception {
		int partyCount = tasks.size();
		CountDownLatch readyLatch = new CountDownLatch(partyCount);
		CountDownLatch startGate = new CountDownLatch(1);
		ExecutorService executor = Executors.newFixedThreadPool(partyCount);
		try {
			List<Future<AttemptOutcome>> futures = new ArrayList<>(partyCount);
			for (Callable<AttemptOutcome> task : tasks) {
				futures.add(executor.submit(() -> {
					readyLatch.countDown();
					if (!startGate.await(10, TimeUnit.SECONDS)) {
						throw new IllegalStateException("Timed out waiting for concurrency start gate");
					}
					return task.call();
				}));
			}
			assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
			startGate.countDown();

			List<AttemptOutcome> outcomes = new ArrayList<>(partyCount);
			for (Future<AttemptOutcome> future : futures) {
				outcomes.add(future.get(15, TimeUnit.SECONDS));
			}
			return outcomes;
		}
		finally {
			executor.shutdownNow();
		}
	}

	private static Payment succeededPayment(UUID paymentId, UUID orderId) {
		return Payment.succeeded(
				paymentId,
				orderId,
				Money.of(new BigDecimal("125.0000"), "PLN"),
				new PaymentChargeResult(BLIK, "sim-blik-ref-" + paymentId),
				FIXED_TIMESTAMP
		);
	}

	private void insertRawPayment(
			UUID id,
			UUID orderId,
			BigDecimal amount,
			String currency,
			String provider,
			String providerReference,
			String status,
			String failureReason,
			Timestamp createdAt,
			Timestamp updatedAt
	) {
		jdbcClient.sql("""
				INSERT INTO payments (
					id, order_id, amount, currency, provider,
					provider_reference, status, failure_reason, created_at, updated_at
				)
				VALUES (
					:id, :orderId, :amount, :currency, :provider,
					:providerReference, :status, :failureReason, :createdAt, :updatedAt
				)
				""")
				.param("id", id)
				.param("orderId", orderId)
				.param("amount", amount)
				.param("currency", currency)
				.param("provider", provider)
				.param("providerReference", providerReference)
				.param("status", status)
				.param("failureReason", failureReason)
				.param("createdAt", createdAt)
				.param("updatedAt", updatedAt)
				.update();
	}

	private long countPaymentsForOrders(List<UUID> orderIds) {
		return jdbcClient.sql("SELECT COUNT(*) FROM payments WHERE order_id IN (:orderIds)")
				.param("orderIds", orderIds)
				.query(Long.class)
				.single();
	}

	private long countProcessedEventsForIds(List<UUID> eventIds) {
		return jdbcClient.sql("SELECT COUNT(*) FROM processed_events WHERE event_id IN (:eventIds)")
				.param("eventIds", eventIds)
				.query(Long.class)
				.single();
	}

	private long countOutboxForOrders(List<UUID> orderIds) {
		return jdbcClient.sql("SELECT COUNT(*) FROM outbox_events WHERE aggregate_id IN (:orderIds)")
				.param("orderIds", orderIds)
				.query(Long.class)
				.single();
	}

	private void assertOutboxEvent(Payment payment, String expectedEventType) {
		assertThat(countOutboxForOrders(List.of(payment.orderId()))).isEqualTo(1);
		OutboxRow outbox = jdbcClient.sql("""
				SELECT id, aggregate_type, aggregate_id, event_type, schema_version,
				       payload::text AS payload, status, created_at, next_attempt_at
				FROM outbox_events
				WHERE aggregate_id = :orderId
				""")
				.param("orderId", payment.orderId())
				.query((resultSet, rowNumber) -> new OutboxRow(
						resultSet.getObject("id", UUID.class),
						resultSet.getString("aggregate_type"),
						resultSet.getObject("aggregate_id", UUID.class),
						resultSet.getString("event_type"),
						resultSet.getInt("schema_version"),
						resultSet.getString("payload"),
						resultSet.getString("status"),
						resultSet.getTimestamp("created_at").toInstant(),
						resultSet.getTimestamp("next_attempt_at").toInstant()
				))
				.single();

		assertThat(outbox.aggregateType()).isEqualTo("Payment");
		assertThat(outbox.aggregateId()).isEqualTo(payment.orderId());
		assertThat(outbox.eventType()).isEqualTo(expectedEventType);
		assertThat(outbox.schemaVersion()).isEqualTo(1);
		assertThat(outbox.status()).isEqualTo("PENDING");
		assertThat(outbox.createdAt().getNano() % 1_000).isZero();
		assertThat(outbox.nextAttemptAt()).isEqualTo(outbox.createdAt());

		JsonNode envelope = JSON_MAPPER.readTree(outbox.payload());
		assertThat(envelope.get("eventId").asString()).isEqualTo(outbox.id().toString());
		assertThat(envelope.get("eventType").asString()).isEqualTo(expectedEventType);
		assertThat(envelope.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(envelope.get("occurredAt").asString()).isEqualTo(payment.createdAt().toString());
		assertThat(envelope.get("aggregateId").asString()).isEqualTo(payment.orderId().toString());

		JsonNode payload = envelope.get("payload");
		assertThat(payload.get("paymentId").asString()).isEqualTo(payment.id().toString());
		assertThat(payload.get("orderId").asString()).isEqualTo(payment.orderId().toString());
		assertThat(payload.get("amount").asString())
				.isEqualTo(payment.money().amount().setScale(4).toPlainString());
		assertThat(payload.get("currency").asString()).isEqualTo(payment.money().currency());
		assertThat(payload.get("provider").asString()).isEqualTo(payment.provider().code());
		assertThat(payload.has("providerReference")).isTrue();
		if (payment.providerReference() == null) {
			assertThat(payload.get("providerReference").isNull()).isTrue();
		}
		else {
			assertThat(payload.get("providerReference").asString()).isEqualTo(payment.providerReference());
		}
		assertThat(payload.get("status").asString()).isEqualTo(payment.status().name());
		if (payment.status() == PaymentStatus.FAILED) {
			assertThat(payload.get("failureReason").asString()).isEqualTo(payment.failureReason());
		}
		else {
			assertThat(payload.has("failureReason")).isFalse();
		}
	}

	private record OutboxRow(
			UUID id,
			String aggregateType,
			UUID aggregateId,
			String eventType,
			int schemaVersion,
			String payload,
			String status,
			Instant createdAt,
			Instant nextAttemptAt
	) {

	}

	private record AttemptOutcome(
			Payment payment,
			ProcessedEvent event,
			RuntimeException failure
	) {

		boolean succeeded() {
			return failure == null;
		}

	}

}
