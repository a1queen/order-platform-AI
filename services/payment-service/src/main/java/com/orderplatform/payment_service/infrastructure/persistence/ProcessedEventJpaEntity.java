package com.orderplatform.payment_service.infrastructure.persistence;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

@Entity
@Table(name = "processed_events")
class ProcessedEventJpaEntity implements Persistable<UUID> {

	@Id
	@Column(name = "event_id", nullable = false, updatable = false)
	private UUID eventId;

	@Column(name = "order_id", nullable = false, updatable = false)
	private UUID orderId;

	@Column(name = "event_type", nullable = false, length = 128, updatable = false)
	private String eventType;

	@Column(name = "processed_at", nullable = false, updatable = false)
	private Instant processedAt;

	@Transient
	private boolean isNew;

	protected ProcessedEventJpaEntity() {
		this.isNew = false;
	}

	ProcessedEventJpaEntity(
			UUID eventId,
			UUID orderId,
			String eventType,
			Instant processedAt
	) {
		this.eventId = eventId;
		this.orderId = orderId;
		this.eventType = eventType;
		this.processedAt = processedAt;
		this.isNew = true;
	}

	@PostLoad
	@PostPersist
	private void markNotNew() {
		this.isNew = false;
	}

	@Override
	public UUID getId() {
		return eventId;
	}

	@Override
	public boolean isNew() {
		return isNew;
	}

	UUID getEventId() {
		return eventId;
	}

	UUID getOrderId() {
		return orderId;
	}

	String getEventType() {
		return eventType;
	}

	Instant getProcessedAt() {
		return processedAt;
	}

}
