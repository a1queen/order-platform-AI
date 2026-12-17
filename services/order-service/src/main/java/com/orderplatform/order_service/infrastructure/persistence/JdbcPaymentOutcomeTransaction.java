package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

import com.orderplatform.order_service.application.PaymentOutcomeResult;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeSession;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeSession.OrderSnapshot;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.domain.OrderStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

public class JdbcPaymentOutcomeTransaction implements PaymentOutcomeTransaction {

	private final JdbcClient jdbcClient;

	public JdbcPaymentOutcomeTransaction(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Override
	@Transactional(isolation = Isolation.READ_COMMITTED, rollbackFor = RuntimeException.class)
	public PaymentOutcomeResult execute(Function<PaymentOutcomeSession, PaymentOutcomeResult> operation) {
		Objects.requireNonNull(operation, "operation must not be null");
		return operation.apply(new JdbcPaymentOutcomeSession(jdbcClient));
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

	private static final class JdbcPaymentOutcomeSession implements PaymentOutcomeSession {

		private final JdbcClient jdbcClient;

		private JdbcPaymentOutcomeSession(JdbcClient jdbcClient) {
			this.jdbcClient = jdbcClient;
		}

		@Override
		public boolean recordProcessedEvent(UUID eventId, UUID orderId, String eventType, Instant processedAt) {
			int inserted = jdbcClient.sql("""
					INSERT INTO processed_events (event_id, order_id, event_type, processed_at)
					VALUES (:eventId, :orderId, :eventType, :processedAt)
					ON CONFLICT (event_id) DO NOTHING
					""")
					.param("eventId", eventId)
					.param("orderId", orderId)
					.param("eventType", eventType)
					.param("processedAt", toUtcMicros(processedAt))
					.update();
			return inserted == 1;
		}

		@Override
		public Optional<OrderSnapshot> findOrderForUpdate(UUID orderId) {
			List<OrderSnapshot> orders = jdbcClient.sql("""
					SELECT currency, total_amount, status
					FROM orders
					WHERE id = :orderId
					FOR UPDATE
					""")
					.param("orderId", orderId)
					.query((rs, _) -> new OrderSnapshot(
							rs.getString("currency"),
							rs.getBigDecimal("total_amount"),
							OrderStatus.valueOf(rs.getString("status"))
					))
					.list();
			return orders.stream().findFirst();
		}

		@Override
		public void updateOrderStatus(UUID orderId, OrderStatus expectedStatus, OrderStatus status, Instant updatedAt) {
			int updated = jdbcClient.sql("""
					UPDATE orders
					SET status = :status,
					    updated_at = GREATEST(created_at, :updatedAt)
					WHERE id = :orderId
					  AND status = :expectedStatus
					""")
					.param("status", status.name())
					.param("updatedAt", toUtcMicros(updatedAt))
					.param("orderId", orderId)
					.param("expectedStatus", expectedStatus.name())
					.update();
			if (updated != 1) {
				throw new IllegalStateException("Expected one order with the locked status to be updated (orderId=" + orderId + ")");
			}
		}

	}

}