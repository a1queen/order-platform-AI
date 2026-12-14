package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OrderColumn;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

@Entity
@Table(name = "orders")
class OrderJpaEntity implements Persistable<UUID> {

	@Id
	@Column(name = "id", nullable = false, updatable = false)
	private UUID id;

	@Column(name = "customer_id", nullable = false, updatable = false)
	private UUID customerId;

	@Column(name = "currency", nullable = false, length = 3, updatable = false)
	private String currency;

	@Enumerated(EnumType.STRING)
	@Column(name = "status", nullable = false, length = 32)
	private OrderStatus status;

	@Column(name = "total_amount", nullable = false, precision = 19, scale = 4, updatable = false)
	private BigDecimal totalAmount;

	@Column(name = "idempotency_key", nullable = false, length = 128, updatable = false)
	private String idempotencyKey;

	@Column(name = "request_hash", nullable = false, length = 64, updatable = false)
	private String requestHash;

	@Column(name = "created_at", nullable = false, updatable = false)
	private Instant createdAt;

	@Column(name = "updated_at", nullable = false)
	private Instant updatedAt;

	@ElementCollection(fetch = FetchType.LAZY)
	@CollectionTable(name = "order_items", joinColumns = @JoinColumn(name = "order_id", nullable = false))
	@OrderColumn(name = "line_number", nullable = false)
	private List<OrderItemEmbeddable> items = new ArrayList<>();

	@Transient
	private boolean isNew;

	protected OrderJpaEntity() {
		this.isNew = false;
	}

	OrderJpaEntity(
			UUID id,
			UUID customerId,
			String currency,
			OrderStatus status,
			BigDecimal totalAmount,
			String idempotencyKey,
			String requestHash,
			Instant createdAt,
			List<OrderItemEmbeddable> items
	) {
		this.id = id;
		this.customerId = customerId;
		this.currency = currency;
		this.status = status;
		this.totalAmount = totalAmount;
		this.idempotencyKey = idempotencyKey;
		this.requestHash = requestHash;
		this.createdAt = createdAt;
		this.updatedAt = createdAt;
		this.items = new ArrayList<>(items);
		this.isNew = true;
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

	UUID getCustomerId() {
		return customerId;
	}

	String getCurrency() {
		return currency;
	}

	OrderStatus getStatus() {
		return status;
	}

	BigDecimal getTotalAmount() {
		return totalAmount;
	}

	String getIdempotencyKey() {
		return idempotencyKey;
	}

	String getRequestHash() {
		return requestHash;
	}

	Instant getCreatedAt() {
		return createdAt;
	}

	Instant getUpdatedAt() {
		return updatedAt;
	}

	List<OrderItemEmbeddable> getItems() {
		return items;
	}

}
