package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JdbcOrderExpirationAdapter implements OrderExpirationPort {

	private final JdbcClient jdbcClient;

	JdbcOrderExpirationAdapter(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public int expireCreatedOrders(Instant cutoff, Instant now, int batchSize) {
		Objects.requireNonNull(cutoff, "cutoff must not be null");
		Objects.requireNonNull(now, "now must not be null");
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}

		return jdbcClient.sql("""
				WITH eligible_orders AS (
				    SELECT id
				    FROM orders
				    WHERE status = 'CREATED'
				      AND created_at <= :cutoff
				    ORDER BY created_at ASC, id ASC
				    LIMIT :batchSize
				    FOR UPDATE SKIP LOCKED
				)
				UPDATE orders AS order_row
				SET status = 'EXPIRED',
				    updated_at = GREATEST(order_row.created_at, :now)
			FROM eligible_orders
			WHERE order_row.id = eligible_orders.id
			  AND order_row.status = 'CREATED'
			RETURNING order_row.id
			""")
				.param("cutoff", toUtcMicros(cutoff))
				.param("now", toUtcMicros(now))
				.param("batchSize", batchSize)
				.query(UUID.class)
				.list()
				.size();
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

}