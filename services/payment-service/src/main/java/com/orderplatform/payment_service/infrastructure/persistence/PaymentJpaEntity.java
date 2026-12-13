package com.orderplatform.payment_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.domain.PaymentStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import org.springframework.data.domain.Persistable;

@Entity
@Table(name = "payments")
class PaymentJpaEntity implements Persistable<UUID> {

	@Id
	@Column(name = "id", nullable = false, updatable = false)
	private UUID id;

	@Column(name = "order_id", nullable = false, updatable = false, unique = true)
	private UUID orderId;

	@Column(name = "amount", nullable = false, precision = 19, scale = 4, updatable = false)
	private BigDecimal amount;

	@Column(name = "currency", nullable = false, length = 3, updatable = false)
	private String currency;

	@Column(name = "provider", nullable = false, length = 32, updatable = false)
	private String provider;

	@Column(name = "provider_reference", length = 128, updatable = false)
	private String providerReference;

	@Enumerated(EnumType.STRING)
	@Column(name = "status", nullable = false, length = 32, updatable = false)
	private PaymentStatus status;

	@Column(name = "failure_reason", length = 512, updatable = false)
	private String failureReason;

	@Column(name = "created_at", nullable = false, updatable = false)
	private Instant createdAt;

	@Column(name = "updated_at", nullable = false)
	private Instant updatedAt;

	@Transient
	private boolean isNew;

	protected PaymentJpaEntity() {
		this.isNew = false;
	}

	PaymentJpaEntity(
			UUID id,
			UUID orderId,
			BigDecimal amount,
			String currency,
			String provider,
			String providerReference,
			PaymentStatus status,
			String failureReason,
			Instant createdAt,
			Instant updatedAt
	) {
		this.id = id;
		this.orderId = orderId;
		this.amount = amount;
		this.currency = currency;
		this.provider = provider;
		this.providerReference = providerReference;
		this.status = status;
		this.failureReason = failureReason;
		this.createdAt = createdAt;
		this.updatedAt = updatedAt;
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

	UUID getOrderId() {
		return orderId;
	}

	BigDecimal getAmount() {
		return amount;
	}

	String getCurrency() {
		return currency;
	}

	String getProvider() {
		return provider;
	}

	String getProviderReference() {
		return providerReference;
	}

	PaymentStatus getStatus() {
		return status;
	}

	String getFailureReason() {
		return failureReason;
	}

	Instant getCreatedAt() {
		return createdAt;
	}

	Instant getUpdatedAt() {
		return updatedAt;
	}

}
