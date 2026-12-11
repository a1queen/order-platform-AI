package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

@Embeddable
class OrderItemEmbeddable {

	@Column(name = "product_id", nullable = false, updatable = false)
	private UUID productId;

	@Column(name = "quantity", nullable = false, updatable = false)
	private int quantity;

	@Column(name = "unit_price", nullable = false, precision = 19, scale = 4, updatable = false)
	private BigDecimal unitPrice;

	protected OrderItemEmbeddable() {
	}

	OrderItemEmbeddable(UUID productId, int quantity, BigDecimal unitPrice) {
		this.productId = productId;
		this.quantity = quantity;
		this.unitPrice = unitPrice;
	}

	UUID getProductId() {
		return productId;
	}

	int getQuantity() {
		return quantity;
	}

	BigDecimal getUnitPrice() {
		return unitPrice;
	}

}
