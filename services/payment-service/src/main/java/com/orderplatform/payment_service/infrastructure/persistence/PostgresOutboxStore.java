package com.orderplatform.payment_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.payment_service.infrastructure.outbox.ClaimedOutboxEvent;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public class PostgresOutboxStore implements OutboxStore {

	private final JdbcClient jdbcClient;
	private SpringDataOutboxEventRepository outboxEventRepository;

	public PostgresOutboxStore(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Autowired
	void setOutboxEventRepository(SpringDataOutboxEventRepository outboxEventRepository) {
		this.outboxEventRepository = Objects.requireNonNull(
				outboxEventRepository,
				"outboxEventRepository must not be null"
		);
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public List<ClaimedOutboxEvent> claimNextBatch(int batchSize, Instant now, Instant leaseUntil) {
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be >= 1");
		}
		Objects.requireNonNull(now, "now must not be null");
		Objects.requireNonNull(leaseUntil, "leaseUntil must not be null");
		Instant nowMicros = toMicros(now);
		Instant leaseUntilMicros = toMicros(leaseUntil);
		if (!leaseUntilMicros.isAfter(nowMicros)) {
			throw new IllegalArgumentException("leaseUntil must be after now");
		}

		List<ClaimedOutboxEvent> dueRows = jdbcClient.sql("""
				SELECT id, aggregate_type, aggregate_id, event_type, schema_version,
				       payload::text AS payload, retry_count, created_at
				FROM outbox_events
				WHERE status = 'PENDING'
				  AND next_attempt_at <= :now
				ORDER BY next_attempt_at ASC, created_at ASC, id ASC
				LIMIT :batchSize
				FOR UPDATE SKIP LOCKED
				""")
				.param("now", toUtcMicros(nowMicros))
				.param("batchSize", batchSize)
				.query((rs, _) -> new ClaimedOutboxEvent(
						rs.getObject("id", UUID.class),
						rs.getString("aggregate_type"),
						rs.getObject("aggregate_id", UUID.class),
						rs.getString("event_type"),
						rs.getInt("schema_version"),
						rs.getString("payload"),
						rs.getInt("retry_count"),
						leaseUntilMicros,
						rs.getObject("created_at", OffsetDateTime.class).toInstant().truncatedTo(ChronoUnit.MICROS)
				))
				.list();

		if (dueRows.isEmpty()) {
			return List.of();
		}

		List<UUID> ids = dueRows.stream().map(ClaimedOutboxEvent::id).toList();
		jdbcClient.sql("""
				UPDATE outbox_events
				SET next_attempt_at = :leaseUntil
				WHERE id IN (:ids)
				  AND status = 'PENDING'
				""")
				.param("leaseUntil", toUtcMicros(leaseUntilMicros))
				.param("ids", ids)
				.update();

		return dueRows;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean markPublished(UUID id, Instant claimedUntil, Instant publishedAt) {
		Objects.requireNonNull(publishedAt, "publishedAt must not be null");
		Optional<OutboxEventJpaEntity> leasedEvent = findLeasedPending(id, claimedUntil);
		if (leasedEvent.isEmpty()) {
			return false;
		}

		leasedEvent.orElseThrow().markPublished(toMicros(publishedAt));
		outboxEventRepository.saveAndFlush(leasedEvent.orElseThrow());
		return true;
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
		Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
		Objects.requireNonNull(lastError, "lastError must not be null");
		Optional<OutboxEventJpaEntity> leasedEvent = findLeasedPending(id, claimedUntil);
		if (leasedEvent.isEmpty()) {
			return false;
		}

		leasedEvent.orElseThrow().markRetry(
				newRetryCount,
				toMicros(nextAttemptAt),
				lastError
		);
		outboxEventRepository.saveAndFlush(leasedEvent.orElseThrow());
		return true;
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public boolean markFailed(UUID id, Instant claimedUntil, int newRetryCount, String lastError) {
		Objects.requireNonNull(lastError, "lastError must not be null");
		Optional<OutboxEventJpaEntity> leasedEvent = findLeasedPending(id, claimedUntil);
		if (leasedEvent.isEmpty()) {
			return false;
		}

		leasedEvent.orElseThrow().markFailed(newRetryCount, lastError);
		outboxEventRepository.saveAndFlush(leasedEvent.orElseThrow());
		return true;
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

	private Optional<OutboxEventJpaEntity> findLeasedPending(UUID id, Instant claimedUntil) {
		Objects.requireNonNull(id, "id must not be null");
		Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
		return outboxEventRepository.findByIdForUpdate(id)
				.filter(event -> event.getStatus() == OutboxStatus.PENDING)
				.filter(event -> event.getNextAttemptAt().equals(toMicros(claimedUntil)));
	}

	private static Instant toMicros(Instant instant) {
		return instant.truncatedTo(ChronoUnit.MICROS);
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(toMicros(instant), ZoneOffset.UTC);
	}

}