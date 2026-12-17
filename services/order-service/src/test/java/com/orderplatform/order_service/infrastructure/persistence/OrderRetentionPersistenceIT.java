package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import com.orderplatform.order_service.application.port.out.OrderRetentionPort;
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
@Import(JdbcOrderRetentionAdapter.class)
class OrderRetentionPersistenceIT {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");
	private static final Instant CUTOFF = Instant.parse("2026-05-01T11:00:00.000000Z");

	@Container
	private static final PostgreSQLContainer postgres =
			new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private OrderRetentionPort orderRetentionPort;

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
	void deletesPublishedOutboxRowsInBoundedBatchesAndPreservesOtherStatuses() {
		UUID oldestPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T09:00:00Z"));
		UUID nextPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T09:30:00Z"));
		UUID finalOldPublishedId = insertOutbox("PUBLISHED", Instant.parse("2026-05-01T10:00:00Z"));
		UUID boundaryPublishedId = insertOutbox("PUBLISHED", CUTOFF);
		UUID nullPublishedAtId = insertOutbox("PUBLISHED", null);
		UUID pendingId = insertOutbox("PENDING", Instant.parse("2026-05-01T09:00:00Z"));
		UUID failedId = insertOutbox("FAILED", Instant.parse("2026-05-01T09:00:00Z"));

		assertThat(orderRetentionPort.deletePublishedOutboxBatch(CUTOFF, 2)).isEqualTo(2);
		assertThat(outboxExists(oldestPublishedId)).isFalse();
		assertThat(outboxExists(nextPublishedId)).isFalse();
		assertThat(outboxExists(finalOldPublishedId)).isTrue();
		assertThat(outboxExists(boundaryPublishedId)).isTrue();
		assertThat(outboxExists(nullPublishedAtId)).isTrue();
		assertThat(outboxExists(pendingId)).isTrue();
		assertThat(outboxExists(failedId)).isTrue();

		assertThat(orderRetentionPort.deletePublishedOutboxBatch(CUTOFF, 2)).isEqualTo(1);
		assertThat(outboxExists(finalOldPublishedId)).isFalse();
		assertThat(outboxExists(boundaryPublishedId)).isTrue();
	}

	@Test
	void deletesProcessedEventsInBoundedBatchesAndRetainsTheCutoffBoundary() {
		UUID oldestEventId = insertProcessedEvent(Instant.parse("2026-05-01T09:00:00Z"));
		UUID nextEventId = insertProcessedEvent(Instant.parse("2026-05-01T09:30:00Z"));
		UUID finalOldEventId = insertProcessedEvent(Instant.parse("2026-05-01T10:00:00Z"));
		UUID boundaryEventId = insertProcessedEvent(CUTOFF);

		assertThat(orderRetentionPort.deleteProcessedEventsBatch(CUTOFF, 2)).isEqualTo(2);
		assertThat(processedEventExists(oldestEventId)).isFalse();
		assertThat(processedEventExists(nextEventId)).isFalse();
		assertThat(processedEventExists(finalOldEventId)).isTrue();
		assertThat(processedEventExists(boundaryEventId)).isTrue();

		assertThat(orderRetentionPort.deleteProcessedEventsBatch(CUTOFF, 2)).isEqualTo(1);
		assertThat(processedEventExists(finalOldEventId)).isFalse();
		assertThat(processedEventExists(boundaryEventId)).isTrue();
	}

	private UUID insertOutbox(String status, Instant publishedAt) {
		UUID id = UUID.randomUUID();
		jdbcClient.sql("""
				INSERT INTO outbox_events (
				    id, aggregate_type, aggregate_id, event_type, schema_version, payload,
				    status, retry_count, next_attempt_at, created_at, published_at
				)
				VALUES (
				    :id, 'Order', :aggregateId, 'order.created', 1, '{}'::jsonb,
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
				VALUES (:eventId, :orderId, 'payment.succeeded', :processedAt)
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