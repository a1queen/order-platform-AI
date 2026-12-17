package com.orderplatform.payment_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.PaymentRetentionPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class PaymentRetentionPersistenceIT {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");
	private static final Instant CUTOFF = Instant.parse("2026-05-01T11:00:00.000000Z");

	@Autowired
	private PaymentRetentionPort paymentRetentionPort;

	@Autowired
	private JdbcClient jdbcClient;

	@BeforeEach
	void cleanDatabase() {
		jdbcClient.sql("TRUNCATE TABLE payments, processed_events, outbox_events").update();
	}

	@Test
	void deletesPublishedOutboxRowsInBoundedBatchesAndPreservesOtherStatuses() {
		UUID oldestPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T09:00:00Z"));
		UUID nextPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T09:30:00Z"));
		UUID finalOldPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T10:00:00Z"));
		UUID boundaryPublishedId = insertOutbox("PUBLISHED", CUTOFF);
		UUID nullPublishedAtId = insertOutbox("PUBLISHED", null);
		UUID pendingId = insertOutbox("PENDING", Instant.parse("2026-05-01T09:00:00Z"));
		UUID failedId = insertOutbox("FAILED", Instant.parse("2026-05-01T09:00:00Z"));

		assertThat(paymentRetentionPort.deletePublishedOutboxBatch(CUTOFF, 2)).isEqualTo(2);
		assertThat(outboxExists(oldestPublishedId)).isFalse();
		assertThat(outboxExists(nextPublishedId)).isFalse();
		assertThat(outboxExists(finalOldPublishedId)).isTrue();
		assertThat(outboxExists(boundaryPublishedId)).isTrue();
		assertThat(outboxExists(nullPublishedAtId)).isTrue();
		assertThat(outboxExists(pendingId)).isTrue();
		assertThat(outboxExists(failedId)).isTrue();

		assertThat(paymentRetentionPort.deletePublishedOutboxBatch(CUTOFF, 2)).isEqualTo(1);
		assertThat(outboxExists(finalOldPublishedId)).isFalse();
		assertThat(outboxExists(boundaryPublishedId)).isTrue();
		assertThat(outboxExists(pendingId)).isTrue();
		assertThat(outboxExists(failedId)).isTrue();
	}

	@Test
	void deletesProcessedEventsInBoundedBatchesAndRetainsTheCutoffBoundary() {
		UUID oldestEventId = insertProcessedEvent(Instant.parse("2026-05-01T09:00:00Z"));
		UUID nextEventId = insertProcessedEvent(Instant.parse("2026-05-01T09:30:00Z"));
		UUID finalOldEventId = insertProcessedEvent(Instant.parse("2026-05-01T10:00:00Z"));
		UUID boundaryEventId = insertProcessedEvent(CUTOFF);

		assertThat(paymentRetentionPort.deleteProcessedEventsBatch(CUTOFF, 2)).isEqualTo(2);
		assertThat(processedEventExists(oldestEventId)).isFalse();
		assertThat(processedEventExists(nextEventId)).isFalse();
		assertThat(processedEventExists(finalOldEventId)).isTrue();
		assertThat(processedEventExists(boundaryEventId)).isTrue();

		assertThat(paymentRetentionPort.deleteProcessedEventsBatch(CUTOFF, 2)).isEqualTo(1);
		assertThat(processedEventExists(finalOldEventId)).isFalse();
		assertThat(processedEventExists(boundaryEventId)).isTrue();
	}

	@Test
	void appliesV5RetentionIndexesWithoutReplacingThePendingPollIndex() {
		Boolean v5Applied = jdbcClient.sql(
				"SELECT EXISTS (SELECT 1 FROM flyway_schema_history WHERE version = '5' AND success = true)"
		).query(Boolean.class).single();
		assertThat(v5Applied).isTrue();

		List<String> indexNames = jdbcClient.sql("""
				SELECT indexname
				FROM pg_indexes
				WHERE schemaname = 'public'
				  AND tablename IN ('outbox_events', 'processed_events')
				ORDER BY indexname
				""")
				.query(String.class)
				.list();
		assertThat(indexNames).containsExactly(
				"idx_outbox_events_pending_poll",
				"idx_outbox_events_published_retention",
				"idx_processed_events_retention",
				"pk_outbox_events",
				"pk_processed_events"
		);
	}

	private UUID insertOutbox(String status, Instant publishedAt) {
		UUID id = UUID.randomUUID();
		jdbcClient.sql("""
				INSERT INTO outbox_events (
				    id, aggregate_type, aggregate_id, event_type, schema_version, payload,
				    status, retry_count, next_attempt_at, created_at, published_at
				)
				VALUES (
				    :id, 'Payment', :aggregateId, 'payment.succeeded', 1, '{}'::jsonb,
				    :status, 0, :now, :now, CAST(:publishedAt AS TIMESTAMPTZ)
				)
			""")
				.param("id", id)
				.param("aggregateId", UUID.randomUUID())
				.param("status", status)
				.param("now", toUtc(NOW))
				.param("publishedAt", publishedAt == null ? null : toUtc(publishedAt))
				.update();
		return id;
	}

	private UUID insertProcessedEvent(Instant processedAt) {
		UUID eventId = UUID.randomUUID();
		jdbcClient.sql("""
				INSERT INTO processed_events (event_id, order_id, event_type, processed_at)
				VALUES (:eventId, :orderId, 'order.created', :processedAt)
			""")
				.param("eventId", eventId)
				.param("orderId", UUID.randomUUID())
				.param("processedAt", toUtc(processedAt))
				.update();
		return eventId;
	}

	private boolean outboxExists(UUID id) {
		return jdbcClient.sql("SELECT EXISTS (SELECT 1 FROM outbox_events WHERE id = :id)")
				.param("id", id)
				.query(Boolean.class)
				.single();
	}

	private boolean processedEventExists(UUID eventId) {
		return jdbcClient.sql("SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = :eventId)")
				.param("eventId", eventId)
				.query(Boolean.class)
				.single();
	}

	private static OffsetDateTime toUtc(Instant instant) {
		return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

}