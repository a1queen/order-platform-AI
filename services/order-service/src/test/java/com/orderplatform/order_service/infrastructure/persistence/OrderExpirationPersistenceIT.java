package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(JdbcOrderExpirationAdapter.class)
class OrderExpirationPersistenceIT extends AbstractPersistenceIT {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");
	private static final Instant CUTOFF = Instant.parse("2026-05-01T11:00:00.000000Z");
	private static final UUID CUSTOMER_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");

	@Autowired
	private OrderExpirationPort orderExpirationPort;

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

}