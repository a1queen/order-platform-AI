package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

public record OrderItem(UUID productId, int quantity, BigDecimal unitPrice) {

	public OrderItem {
		Objects.requireNonNull(productId, "productId must not be null");
		if (quantity <= 0) {
			throw new IllegalArgumentException("quantity must be greater than 0");
		}
		unitPrice = MonetaryAmount.normalize(unitPrice);
	}

	public BigDecimal lineTotal() {
		return unitPrice.multiply(BigDecimal.valueOf(quantity));
	}

}
