package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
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

@Tag("integration")
@Testcontainers
@DataJpaTest(properties = "spring.jpa.hibernate.ddl-auto=validate", showSql = false)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
@Import(JdbcOrderExpirationAdapter.class)
class OrderExpirationPersistenceIT {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");
	private static final Instant CUTOFF = Instant.parse("2026-05-01T11:00:00.000000Z");
	private static final UUID CUSTOMER_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");

	@Container
	private static final PostgreSQLContainer postgres =
			new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private OrderExpirationPort orderExpirationPort;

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
	void expiresOnlyEligibleCreatedOrdersInDeterministicBoundedBatches() {
		UUID oldestOrderId = insertOrder(OrderStatus.CREATED, Instant.parse("2026-05-01T09:00:00Z"));
		UUID nextOrderId = insertOrder(OrderStatus.CREATED, Instant.parse("2026-05-01T09:30:00Z"));
		UUID finalEligibleOrderId = insertOrder(OrderStatus.CREATED, CUTOFF);
		UUID recentOrderId = insertOrder(OrderStatus.CREATED, CUTOFF.plusNanos(1_000));
		UUID paidOrderId = insertOrder(OrderStatus.PAID, Instant.parse("2026-05-01T09:00:00Z"));
		UUID failedOrderId = insertOrder(OrderStatus.PAYMENT_FAILED, Instant.parse("2026-05-01T09:00:00Z"));

		assertThat(orderExpirationPort.expireCreatedOrders(CUTOFF, NOW, 2)).isEqualTo(2);
		assertThat(status(oldestOrderId)).isEqualTo(OrderStatus.EXPIRED);
		assertThat(status(nextOrderId)).isEqualTo(OrderStatus.EXPIRED);
		assertThat(status(finalEligibleOrderId)).isEqualTo(OrderStatus.CREATED);
		assertThat(status(recentOrderId)).isEqualTo(OrderStatus.CREATED);
		assertThat(status(paidOrderId)).isEqualTo(OrderStatus.PAID);
		assertThat(status(failedOrderId)).isEqualTo(OrderStatus.PAYMENT_FAILED);
		assertThat(updatedAt(oldestOrderId)).isEqualTo(NOW);

		assertThat(orderExpirationPort.expireCreatedOrders(CUTOFF, NOW, 2)).isEqualTo(1);
		assertThat(status(finalEligibleOrderId)).isEqualTo(OrderStatus.EXPIRED);
		assertThat(status(recentOrderId)).isEqualTo(OrderStatus.CREATED);
	}

	@Test
	void setsUpdatedAtToCreatedAtWhenProvidedNowPrecedesSelectedOrder() {
		Instant createdAt = NOW.plusSeconds(5);
		UUID orderId = insertOrder(OrderStatus.CREATED, createdAt);

		assertThat(orderExpirationPort.expireCreatedOrders(createdAt, NOW, 1)).isEqualTo(1);
		assertThat(status(orderId)).isEqualTo(OrderStatus.EXPIRED);
		assertThat(updatedAt(orderId)).isEqualTo(createdAt);
	}

	private UUID insertOrder(OrderStatus status, Instant createdAt) {
		UUID id = UUID.randomUUID();
		jdbcClient.sql("""
				INSERT INTO orders (
				    id, customer_id, currency, status, total_amount, idempotency_key,
				    request_hash, created_at, updated_at
				)
				VALUES (
				    :id, :customerId, 'EUR', :status, :totalAmount, :idempotencyKey,
				    :requestHash, :createdAt, :createdAt
				)
				""")
				.param("id", id)
				.param("customerId", CUSTOMER_ID)
				.param("status", status.name())
				.param("totalAmount", new BigDecimal("12.3400"))
				.param("idempotencyKey", "expiration-" + id)
				.param("requestHash", "a".repeat(64))
				.param("createdAt", toUtc(createdAt))
				.update();
		return id;
	}

	private OrderStatus status(UUID orderId) {
		return jdbcClient.sql("SELECT status FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query((rs, _) -> OrderStatus.valueOf(rs.getString("status")))
				.single();
	}

	private Instant updatedAt(UUID orderId) {
		return jdbcClient.sql("SELECT updated_at FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query((rs, _) -> rs.getObject("updated_at", OffsetDateTime.class).toInstant())
				.single();
	}

	private static OffsetDateTime toUtc(Instant instant) {
		return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

}