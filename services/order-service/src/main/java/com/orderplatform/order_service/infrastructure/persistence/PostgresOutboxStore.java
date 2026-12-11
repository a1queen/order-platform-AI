package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.infrastructure.outbox.ClaimedOutboxEvent;
import com.orderplatform.order_service.infrastructure.outbox.OutboxStore;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class PostgresOutboxStore implements OutboxStore {

	private final JdbcClient jdbcClient;

	PostgresOutboxStore(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public List<ClaimedOutboxEvent> claimNextBatch(int batchSize, Instant now, Instant leaseUntil) {
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be >= 1");
		}
		Objects.requireNonNull(now, "now must not be null");
		Objects.requireNonNull(leaseUntil, "leaseUntil must not be null");

		OffsetDateTime nowUtc = toUtcMicros(now);
		OffsetDateTime leaseUntilUtc = toUtcMicros(leaseUntil);

		List<ClaimedOutboxEvent> lockedRows = jdbcClient.sql("""
				SELECT id, aggregate_type, aggregate_id, event_type, schema_version,
				       payload::text AS payload, retry_count, next_attempt_at, created_at
				FROM outbox_events
				WHERE status = 'PENDING'
				  AND next_attempt_at <= :now
				ORDER BY next_attempt_at ASC, created_at ASC, id ASC
				LIMIT :batchSize
				FOR UPDATE SKIP LOCKED
				""")
				.param("now", nowUtc)
				.param("batchSize", batchSize)
				.query((rs, _) -> new ClaimedOutboxEvent(
						rs.getObject("id", UUID.class),
						rs.getString("aggregate_type"),
						rs.getObject("aggregate_id", UUID.class),
						rs.getString("event_type"),
						rs.getInt("schema_version"),
						rs.getString("payload"),
						rs.getInt("retry_count"),
						rs.getObject("next_attempt_at", OffsetDateTime.class).toInstant(),
						rs.getObject("created_at", OffsetDateTime.class).toInstant()
				))
				.list();

		if (lockedRows.isEmpty()) {
			return List.of();
		}

		List<UUID> ids = lockedRows.stream().map(ClaimedOutboxEvent::id).toList();
		jdbcClient.sql("""
				UPDATE outbox_events
				SET next_attempt_at = :leaseUntil
				WHERE id IN (:ids)
				""")
				.param("leaseUntil", leaseUntilUtc)
				.param("ids", ids)
				.update();

		return lockedRows;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean markPublished(UUID id, Instant publishedAt) {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(publishedAt, "publishedAt must not be null");

		int updated = jdbcClient.sql("""
				UPDATE outbox_events
				SET status = 'PUBLISHED',
				    published_at = :publishedAt,
				    last_error = NULL
				WHERE id = :id
				  AND status = 'PENDING'
				""")
				.param("publishedAt", toUtcMicros(publishedAt))
				.param("id", id)
				.update();

		return updated == 1;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean markRetry(
			UUID id,
			Instant claimedUntil,
			int newRetryCount,
			Instant nextAttemptAt,
			String lastError
	) {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
		Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
		Objects.requireNonNull(lastError, "lastError must not be null");

		int updated = jdbcClient.sql("""
				UPDATE outbox_events
				SET status = 'PENDING',
				    retry_count = :newRetryCount,
				    next_attempt_at = :nextAttemptAt,
				    last_error = :lastError
				WHERE id = :id
				  AND status = 'PENDING'
				  AND next_attempt_at = :claimedUntil
				""")
				.param("newRetryCount", newRetryCount)
				.param("nextAttemptAt", toUtcMicros(nextAttemptAt))
				.param("lastError", lastError)
				.param("id", id)
				.param("claimedUntil", toUtcMicros(claimedUntil))
				.update();

		return updated == 1;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean markFailed(
			UUID id,
			Instant claimedUntil,
			int newRetryCount,
			String lastError
	) {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
		Objects.requireNonNull(lastError, "lastError must not be null");

		int updated = jdbcClient.sql("""
				UPDATE outbox_events
				SET status = 'FAILED',
				    retry_count = :newRetryCount,
				    last_error = :lastError
				WHERE id = :id
				  AND status = 'PENDING'
				  AND next_attempt_at = :claimedUntil
				""")
				.param("newRetryCount", newRetryCount)
				.param("lastError", lastError)
				.param("id", id)
				.param("claimedUntil", toUtcMicros(claimedUntil))
				.update();

		return updated == 1;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean deferAfterAggregateFailure(UUID id, Instant claimedUntil, Instant deferredUntil) {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
		Objects.requireNonNull(deferredUntil, "deferredUntil must not be null");

		int updated = jdbcClient.sql("""
				UPDATE outbox_events
				SET next_attempt_at = :deferredUntil
				WHERE id = :id
				  AND status = 'PENDING'
				  AND next_attempt_at = :claimedUntil
				""")
				.param("deferredUntil", toUtcMicros(deferredUntil))
				.param("id", id)
				.param("claimedUntil", toUtcMicros(claimedUntil))
				.update();

		return updated == 1;
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

}
