package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.orderplatform.order_service.application.InvalidOrderStateTransitionException;
import com.orderplatform.order_service.application.OrderNotFoundForPaymentEventException;
import com.orderplatform.order_service.application.OrderPaymentMismatchException;
import com.orderplatform.order_service.application.PaymentOutcome;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import com.orderplatform.order_service.application.PaymentOutcomeResult;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.domain.OrderStatus;
import com.orderplatform.order_service.infrastructure.config.PaymentOutcomeHandlerConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
@Testcontainers
@DataJpaTest(properties = "spring.jpa.hibernate.ddl-auto=validate", showSql = false)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Import({
		PaymentOutcomeHandlerConfiguration.class,
		PaymentOutcomePersistenceIT.ClockConfiguration.class,
		JdbcOrderExpirationAdapter.class
})
class PaymentOutcomePersistenceIT {

	private static final Instant CREATED_AT = Instant.parse("2026-05-01T10:00:00.123456Z");
	private static final Instant OUTCOME_AT = Instant.parse("2026-05-02T12:34:56.654321Z");
	private static final UUID CUSTOMER_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final BigDecimal AMOUNT = new BigDecimal("12.3400");
	private static final String CURRENCY = "EUR";

	@Container
	private static final PostgreSQLContainer postgres =
			new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private PaymentOutcomeHandler paymentOutcomeHandler;

	@Autowired
	private PaymentOutcomeTransaction paymentOutcomeTransaction;

	@Autowired
	private OrderExpirationPort orderExpirationPort;

	@Autowired
	private SpringDataOrderRepository orderJpaRepository;

	@Autowired
	private JdbcClient jdbcClient;

	@DynamicPropertySource
	static void configurePostgres(DynamicPropertyRegistry registry) {
		registry.add("spring.datasource.url", postgres::getJdbcUrl);
		registry.add("spring.datasource.username", postgres::getUsername);
		registry.add("spring.datasource.password", postgres::getPassword);
	}

	@BeforeEach
	void cleanDatabase() {
		jdbcClient.sql("TRUNCATE TABLE processed_events, outbox_events, order_items, orders").update();
	}

	@Test
	void jpaValidatesAndRoundTripsUpdatedAtAndJdbcTransitions() {
		assertThat(AopUtils.isAopProxy(paymentOutcomeTransaction)).isTrue();

		UUID paidOrderId = UUID.randomUUID();
		UUID failedOrderId = UUID.randomUUID();
		persistOrder(paidOrderId, OrderStatus.CREATED);
		persistOrder(failedOrderId, OrderStatus.CREATED);
		assertInitialJpaTimestamps(paidOrderId);
		assertInitialJpaTimestamps(failedOrderId);

		UUID succeededEventId = UUID.randomUUID();
		UUID failedEventId = UUID.randomUUID();
		assertThat(handle(succeededEventId, paidOrderId, PaymentOutcome.SUCCEEDED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.Applied(succeededEventId, paidOrderId, PaymentOutcome.SUCCEEDED));
		assertThat(handle(failedEventId, failedOrderId, PaymentOutcome.FAILED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.Applied(failedEventId, failedOrderId, PaymentOutcome.FAILED));

		OrderJpaEntity loadedPaidOrder = orderJpaRepository.findById(paidOrderId).orElseThrow();
		OrderJpaEntity loadedFailedOrder = orderJpaRepository.findById(failedOrderId).orElseThrow();
		assertThat(loadedPaidOrder.getStatus()).isEqualTo(OrderStatus.PAID);
		assertThat(loadedFailedOrder.getStatus()).isEqualTo(OrderStatus.PAYMENT_FAILED);
		assertThat(loadedPaidOrder.getUpdatedAt()).isEqualTo(OUTCOME_AT);
		assertThat(loadedFailedOrder.getUpdatedAt()).isEqualTo(OUTCOME_AT);
		assertThat(eventType(succeededEventId)).isEqualTo("payment.succeeded");
		assertThat(eventType(failedEventId)).isEqualTo("payment.failed");

		Instant paidUpdatedAt = updatedAt(paidOrderId);
		assertThat(paidUpdatedAt).isAfterOrEqualTo(CREATED_AT);
		assertThat(paidUpdatedAt).isEqualTo(OUTCOME_AT);

		UUID sameOutcomeEventId = UUID.randomUUID();
		assertThat(handle(sameOutcomeEventId, paidOrderId, PaymentOutcome.SUCCEEDED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.SkippedSameOutcome(
						sameOutcomeEventId,
						paidOrderId,
						PaymentOutcome.SUCCEEDED
				));
		assertThat(updatedAt(paidOrderId)).isEqualTo(paidUpdatedAt);

		assertThat(handle(sameOutcomeEventId, paidOrderId, PaymentOutcome.SUCCEEDED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.SkippedDuplicateEvent(sameOutcomeEventId, paidOrderId));
		assertThat(updatedAt(paidOrderId)).isEqualTo(paidUpdatedAt);
	}

	@Test
	void rollsBackProcessedEventOnMissingOrderMismatchAndConflictingTransition() {
		UUID missingOrderId = UUID.randomUUID();
		UUID missingEventId = UUID.randomUUID();
		assertThatThrownBy(() -> handle(missingEventId, missingOrderId, PaymentOutcome.SUCCEEDED, AMOUNT, CURRENCY))
				.isInstanceOf(OrderNotFoundForPaymentEventException.class);
		assertThat(processedEventCount(missingOrderId)).isZero();

		UUID createdOrderId = UUID.randomUUID();
		UUID mismatchEventId = UUID.randomUUID();
		persistOrder(createdOrderId, OrderStatus.CREATED);
		assertThatThrownBy(() -> handle(
					mismatchEventId,
					createdOrderId,
					PaymentOutcome.SUCCEEDED,
					new BigDecimal("12.3500"),
					CURRENCY
				))
				.isInstanceOf(OrderPaymentMismatchException.class);
		assertThat(processedEventCount(createdOrderId)).isZero();
		assertThat(orderJpaRepository.findById(createdOrderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.CREATED);

		UUID terminalOrderId = UUID.randomUUID();
		UUID conflictEventId = UUID.randomUUID();
		persistOrder(terminalOrderId, OrderStatus.PAID);
		assertThatThrownBy(() -> handle(conflictEventId, terminalOrderId, PaymentOutcome.FAILED, AMOUNT, CURRENCY))
				.isInstanceOf(InvalidOrderStateTransitionException.class);
		assertThat(processedEventCount(terminalOrderId)).isZero();
		assertThat(orderJpaRepository.findById(terminalOrderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.PAID);
	}

	@Test
	void duplicateEventRaceCommitsOneMarkerAndSkipsTheLoser() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.CREATED);

		List<Object> results = runConcurrently(
				new PaymentOutcomeCommandSpec(eventId, orderId, PaymentOutcome.SUCCEEDED),
				new PaymentOutcomeCommandSpec(eventId, orderId, PaymentOutcome.SUCCEEDED)
		);

		assertThat(results).filteredOn(PaymentOutcomeResult.Applied.class::isInstance).hasSize(1);
		assertThat(results).filteredOn(PaymentOutcomeResult.SkippedDuplicateEvent.class::isInstance).hasSize(1);
		assertThat(processedEventCount(orderId)).isEqualTo(1);
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.PAID);
	}

	@Test
	void concurrentSameOutcomeEventsSerializeAndRecordBothEventIds() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID firstEventId = UUID.randomUUID();
		UUID secondEventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.CREATED);

		List<Object> results = runConcurrently(
				new PaymentOutcomeCommandSpec(firstEventId, orderId, PaymentOutcome.SUCCEEDED),
				new PaymentOutcomeCommandSpec(secondEventId, orderId, PaymentOutcome.SUCCEEDED)
		);

		assertThat(results).filteredOn(PaymentOutcomeResult.Applied.class::isInstance).hasSize(1);
		assertThat(results).filteredOn(PaymentOutcomeResult.SkippedSameOutcome.class::isInstance).hasSize(1);
		assertThat(processedEventCount(orderId)).isEqualTo(2);
		assertThat(processedEventIds(orderId)).containsExactlyInAnyOrder(firstEventId, secondEventId);
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.PAID);
	}

	@Test
	void concurrentConflictingOutcomesSerializeAndRollBackTheLosingMarker() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID succeededEventId = UUID.randomUUID();
		UUID failedEventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.CREATED);

		List<Object> results = runConcurrently(
				new PaymentOutcomeCommandSpec(succeededEventId, orderId, PaymentOutcome.SUCCEEDED),
				new PaymentOutcomeCommandSpec(failedEventId, orderId, PaymentOutcome.FAILED)
		);

		PaymentOutcomeResult.Applied applied = results.stream()
				.filter(PaymentOutcomeResult.Applied.class::isInstance)
				.map(PaymentOutcomeResult.Applied.class::cast)
				.findFirst()
				.orElseThrow();
		assertThat(results).filteredOn(InvalidOrderStateTransitionException.class::isInstance).hasSize(1);
		assertThat(processedEventCount(orderId)).isEqualTo(1);
		assertThat(processedEventIds(orderId)).containsExactly(applied.eventId());
		OrderStatus expectedStatus = applied.outcome() == PaymentOutcome.SUCCEEDED
				? OrderStatus.PAID
				: OrderStatus.PAYMENT_FAILED;
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(expectedStatus);
	}

	@Test
	void lateSuccessOnExpiredOrderTransitionsToPaid() {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.EXPIRED);

		assertThat(handle(eventId, orderId, PaymentOutcome.SUCCEEDED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.Applied(eventId, orderId, PaymentOutcome.SUCCEEDED));
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.PAID);
		assertThat(processedEventIds(orderId)).containsExactly(eventId);
		assertThat(updatedAt(orderId)).isEqualTo(OUTCOME_AT);
	}

	@Test
	void lateFailureOnExpiredOrderCommitsMarkerWithoutChangingStatus() {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.EXPIRED);
		Instant initialUpdatedAt = updatedAt(orderId);

		assertThat(handle(eventId, orderId, PaymentOutcome.FAILED, AMOUNT, CURRENCY))
				.isEqualTo(new PaymentOutcomeResult.SkippedLateFailure(eventId, orderId));
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.EXPIRED);
		assertThat(processedEventIds(orderId)).containsExactly(eventId);
		assertThat(eventType(eventId)).isEqualTo("payment.failed");
		assertThat(updatedAt(orderId)).isEqualTo(initialUpdatedAt);
	}

	@Test
	void expirationRacingWithPaymentSuccessAlwaysEndsPaid() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.CREATED);

		List<Object> results = runExpirationAndPaymentConcurrently(orderId, eventId, PaymentOutcome.SUCCEEDED);

		assertThat(results).filteredOn(PaymentOutcomeResult.Applied.class::isInstance).hasSize(1);
		assertThat(orderJpaRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(OrderStatus.PAID);
		assertThat(processedEventIds(orderId)).containsExactly(eventId);
	}

	@Test
	void expirationRacingWithPaymentFailureEndsExpiredOrPaymentFailed() throws Exception {
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();
		persistOrder(orderId, OrderStatus.CREATED);

		List<Object> results = runExpirationAndPaymentConcurrently(orderId, eventId, PaymentOutcome.FAILED);

		OrderStatus status = orderJpaRepository.findById(orderId).orElseThrow().getStatus();
		assertThat(status).isIn(OrderStatus.EXPIRED, OrderStatus.PAYMENT_FAILED);
		assertThat(processedEventIds(orderId)).containsExactly(eventId);
		if (status == OrderStatus.EXPIRED) {
			assertThat(results).contains(new PaymentOutcomeResult.SkippedLateFailure(eventId, orderId));
		}
		else {
			assertThat(results).contains(new PaymentOutcomeResult.Applied(eventId, orderId, PaymentOutcome.FAILED));
		}
	}

	private OrderJpaEntity persistOrder(UUID id, OrderStatus status) {
		OrderJpaEntity entity = new OrderJpaEntity(
				id,
				CUSTOMER_ID,
				CURRENCY,
				status,
				AMOUNT,
				"payment-outcome-" + id,
				"a".repeat(64),
				CREATED_AT,
				List.of()
		);
		return orderJpaRepository.saveAndFlush(entity);
	}

	private void assertInitialJpaTimestamps(UUID orderId) {
		OrderJpaEntity loadedOrder = orderJpaRepository.findById(orderId).orElseThrow();
		assertThat(loadedOrder.getUpdatedAt()).isEqualTo(loadedOrder.getCreatedAt());
	}

	private PaymentOutcomeResult handle(
			UUID eventId,
			UUID orderId,
			PaymentOutcome outcome,
			BigDecimal amount,
			String currency
	) {
		return paymentOutcomeHandler.handle(new PaymentOutcomeCommand(
				eventId,
				orderId,
				UUID.randomUUID(),
				outcome,
				amount,
				currency,
				OUTCOME_AT
		));
	}

	private List<Object> runConcurrently(PaymentOutcomeCommandSpec first, PaymentOutcomeCommandSpec second)
			throws Exception {
		try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
			CountDownLatch ready = new CountDownLatch(2);
			CountDownLatch start = new CountDownLatch(1);
			Future<Object> firstResult = executor.submit(() -> executeAfterStart(first, ready, start));
			Future<Object> secondResult = executor.submit(() -> executeAfterStart(second, ready, start));
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			start.countDown();
			return List.of(firstResult.get(20, TimeUnit.SECONDS), secondResult.get(20, TimeUnit.SECONDS));
		}
	}

	private List<Object> runExpirationAndPaymentConcurrently(UUID orderId, UUID eventId, PaymentOutcome outcome)
			throws Exception {
		try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
			CountDownLatch ready = new CountDownLatch(2);
			CountDownLatch start = new CountDownLatch(1);
			Future<Integer> expirationResult = executor.submit(() -> expireAfterStart(ready, start));
			Future<Object> paymentResult = executor.submit(() -> executeAfterStart(
					new PaymentOutcomeCommandSpec(eventId, orderId, outcome), ready, start
			));
			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			start.countDown();
			return List.of(expirationResult.get(20, TimeUnit.SECONDS), paymentResult.get(20, TimeUnit.SECONDS));
		}
	}

	private int expireAfterStart(CountDownLatch ready, CountDownLatch start) throws InterruptedException {
		ready.countDown();
		if (!start.await(10, TimeUnit.SECONDS)) {
			throw new IllegalStateException("Timed out waiting to start concurrent order expiration");
		}
		return orderExpirationPort.expireCreatedOrders(CREATED_AT, OUTCOME_AT, 1);
	}

	private Object executeAfterStart(PaymentOutcomeCommandSpec command, CountDownLatch ready, CountDownLatch start)
			throws InterruptedException {
		ready.countDown();
		if (!start.await(10, TimeUnit.SECONDS)) {
			throw new IllegalStateException("Timed out waiting to start concurrent payment outcome delivery");
		}
		try {
			return handle(command.eventId(), command.orderId(), command.outcome(), AMOUNT, CURRENCY);
		}
		catch (InvalidOrderStateTransitionException exception) {
			return exception;
		}
	}

	private Instant updatedAt(UUID orderId) {
		return jdbcClient.sql("SELECT updated_at FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query((rs, _) -> rs.getObject("updated_at", OffsetDateTime.class).toInstant())
				.single();
	}

	private String eventType(UUID eventId) {
		return jdbcClient.sql("SELECT event_type FROM processed_events WHERE event_id = :eventId")
				.param("eventId", eventId)
				.query(String.class)
				.single();
	}

	private long processedEventCount(UUID orderId) {
		return jdbcClient.sql("SELECT COUNT(*) FROM processed_events WHERE order_id = :orderId")
				.param("orderId", orderId)
				.query(Long.class)
				.single();
	}

	private List<UUID> processedEventIds(UUID orderId) {
		return jdbcClient.sql("SELECT event_id FROM processed_events WHERE order_id = :orderId")
				.param("orderId", orderId)
				.query(UUID.class)
				.list();
	}

	private record PaymentOutcomeCommandSpec(UUID eventId, UUID orderId, PaymentOutcome outcome) {
	}

	@TestConfiguration(proxyBeanMethods = false)
	static class ClockConfiguration {

		@Bean
		Clock paymentOutcomeTestClock() {
			return Clock.fixed(OUTCOME_AT, ZoneOffset.UTC);
		}

	}

}