package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import org.springframework.data.domain.Persistable;

@Entity
@Table(name = "outbox_events")
@SuppressWarnings({ "unused", "FieldCanBeLocal" })
class OutboxEventJpaEntity implements Persistable<UUID> {

	@Id
	@Column(name = "id", nullable = false, updatable = false)
	private UUID id;

	@Column(name = "aggregate_type", nullable = false, length = 64, updatable = false)
	private String aggregateType;

	@Column(name = "aggregate_id", nullable = false, updatable = false)
	private UUID aggregateId;

	@Column(name = "event_type", nullable = false, length = 128, updatable = false)
	private String eventType;

	@Column(name = "schema_version", nullable = false, updatable = false)
	private int schemaVersion;

	@JdbcTypeCode(SqlTypes.JSON)
	@Column(name = "payload", columnDefinition = "jsonb", nullable = false, updatable = false)
	private String payload;

	@Enumerated(EnumType.STRING)
	@Column(name = "status", nullable = false, length = 16)
	private OutboxStatus status;

	@Column(name = "retry_count", nullable = false)
	private int retryCount;

	@Column(name = "next_attempt_at", nullable = false)
	private Instant nextAttemptAt;

	@Column(name = "created_at", nullable = false, updatable = false)
	private Instant createdAt;

	@Column(name = "published_at")
	private Instant publishedAt;

	@Column(name = "last_error", length = 1024)
	private String lastError;

	@Transient
	private boolean isNew;

	protected OutboxEventJpaEntity() {
		this.isNew = false;
	}

	private OutboxEventJpaEntity(
			UUID id,
			String aggregateType,
			UUID aggregateId,
			String eventType,
			int schemaVersion,
			String payload,
			OutboxStatus status,
			int retryCount,
			Instant nextAttemptAt,
			Instant createdAt
	) {
		this.id = Objects.requireNonNull(id, "id must not be null");
		this.aggregateType = Objects.requireNonNull(aggregateType, "aggregateType must not be null");
		this.aggregateId = Objects.requireNonNull(aggregateId, "aggregateId must not be null");
		this.eventType = Objects.requireNonNull(eventType, "eventType must not be null");
		this.schemaVersion = schemaVersion;
		this.payload = Objects.requireNonNull(payload, "payload must not be null");
		this.status = Objects.requireNonNull(status, "status must not be null");
		this.retryCount = retryCount;
		this.nextAttemptAt = Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
		this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
		this.publishedAt = null;
		this.lastError = null;
		this.isNew = true;
	}

	static OutboxEventJpaEntity pending(
			UUID id,
			String aggregateType,
			UUID aggregateId,
			String eventType,
			int schemaVersion,
			String payload,
			Instant now
	) {
		return new OutboxEventJpaEntity(
				id,
				aggregateType,
				aggregateId,
				eventType,
				schemaVersion,
				payload,
				OutboxStatus.PENDING,
				0,
				now,
				now
		);
	}

	@PostLoad
	@PostPersist
	private void markNotNew() {
		this.isNew = false;
	}

	@Override
	public UUID getId() {
		return id;
	}

	@Override
	public boolean isNew() {
		return isNew;
	}

}
