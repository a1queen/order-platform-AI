package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

public record CreateOrderCommand(
		String idempotencyKey,
		UUID customerId,
		String currency,
		List<Item> items
) {

	public CreateOrderCommand {
		items = (items != null) ? List.copyOf(items) : null;
	}

	public record Item(UUID productId, Integer quantity, BigDecimal unitPrice) {
	}

}
