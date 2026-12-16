package com.orderplatform.payment_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.PaymentRetentionPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JdbcPaymentRetentionAdapter implements PaymentRetentionPort {

	private final JdbcClient jdbcClient;

	JdbcPaymentRetentionAdapter(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public int deletePublishedOutboxBatch(Instant cutoff, int batchSize) {
		validateBatch(cutoff, batchSize);
		return jdbcClient.sql("""
				WITH eligible_outbox_events AS (
				    SELECT id
				    FROM outbox_events
				    WHERE status = 'PUBLISHED'
				      AND published_at IS NOT NULL
				      AND published_at < :cutoff
				    ORDER BY published_at ASC, id ASC
				    LIMIT :batchSize
				    FOR UPDATE SKIP LOCKED
				)
				DELETE FROM outbox_events AS outbox_row
				USING eligible_outbox_events
				WHERE outbox_row.id = eligible_outbox_events.id
				  AND outbox_row.status = 'PUBLISHED'
				  AND outbox_row.published_at IS NOT NULL
				  AND outbox_row.published_at < :cutoff
				RETURNING outbox_row.id
			""")
				.param("cutoff", toUtcMicros(cutoff))
				.param("batchSize", batchSize)
				.query(UUID.class)
				.list()
				.size();
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public int deleteProcessedEventsBatch(Instant cutoff, int batchSize) {
		validateBatch(cutoff, batchSize);
		return jdbcClient.sql("""
				WITH eligible_processed_events AS (
				    SELECT event_id
				    FROM processed_events
				    WHERE processed_at < :cutoff
				    ORDER BY processed_at ASC, event_id ASC
				    LIMIT :batchSize
				    FOR UPDATE SKIP LOCKED
				)
				DELETE FROM processed_events AS processed_event
				USING eligible_processed_events
				WHERE processed_event.event_id = eligible_processed_events.event_id
				  AND processed_event.processed_at < :cutoff
				RETURNING processed_event.event_id
			""")
				.param("cutoff", toUtcMicros(cutoff))
				.param("batchSize", batchSize)
				.query(UUID.class)
				.list()
				.size();
	}

	private static void validateBatch(Instant cutoff, int batchSize) {
		Objects.requireNonNull(cutoff, "cutoff must not be null");
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

}