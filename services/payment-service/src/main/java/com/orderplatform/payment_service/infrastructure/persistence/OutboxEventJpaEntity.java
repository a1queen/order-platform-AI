package com.orderplatform.payment_service.infrastructure.persistence;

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
@SuppressWarnings("unused")
class OutboxEventJpaEntity implements Persistable<UUID> {

	private static final int MAX_LAST_ERROR_LENGTH = 1024;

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

	@Column(name = "last_error", length = MAX_LAST_ERROR_LENGTH)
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
		if (schemaVersion < 1) {
			throw new IllegalArgumentException("schemaVersion must be >= 1");
		}
		this.schemaVersion = schemaVersion;
		this.payload = Objects.requireNonNull(payload, "payload must not be null");
		this.status = Objects.requireNonNull(status, "status must not be null");
		if (retryCount < 0) {
			throw new IllegalArgumentException("retryCount must be >= 0");
		}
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

	void markPublished(Instant publishedAt) {
		ensurePending();
		this.status = OutboxStatus.PUBLISHED;
		this.publishedAt = Objects.requireNonNull(publishedAt, "publishedAt must not be null");
		this.lastError = null;
	}

	void markRetry(int newRetryCount, Instant nextAttemptAt, String lastError) {
		ensurePending();
		validateRetryTransition(newRetryCount, lastError);
		this.retryCount = newRetryCount;
		this.nextAttemptAt = Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
		this.lastError = lastError;
	}

	void markFailed(int newRetryCount, String lastError) {
		ensurePending();
		validateRetryTransition(newRetryCount, lastError);
		this.status = OutboxStatus.FAILED;
		this.retryCount = newRetryCount;
		this.lastError = lastError;
	}

	private void ensurePending() {
		if (status != OutboxStatus.PENDING) {
			throw new IllegalStateException("outbox event must be PENDING to transition");
		}
	}

	private void validateRetryTransition(int newRetryCount, String lastError) {
		if (newRetryCount <= retryCount) {
			throw new IllegalArgumentException("newRetryCount must be greater than retryCount");
		}
		Objects.requireNonNull(lastError, "lastError must not be null");
		if (lastError.length() > MAX_LAST_ERROR_LENGTH) {
			throw new IllegalArgumentException("lastError must not exceed " + MAX_LAST_ERROR_LENGTH + " characters");
		}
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

	String getAggregateType() {
		return aggregateType;
	}

	UUID getAggregateId() {
		return aggregateId;
	}

	String getEventType() {
		return eventType;
	}

	int getSchemaVersion() {
		return schemaVersion;
	}

	String getPayload() {
		return payload;
	}

	OutboxStatus getStatus() {
		return status;
	}

	int getRetryCount() {
		return retryCount;
	}

	Instant getNextAttemptAt() {
		return nextAttemptAt;
	}

	Instant getCreatedAt() {
		return createdAt;
	}

	Instant getPublishedAt() {
		return publishedAt;
	}

	String getLastError() {
		return lastError;
	}

	@Override
	public boolean isNew() {
		return isNew;
	}

}