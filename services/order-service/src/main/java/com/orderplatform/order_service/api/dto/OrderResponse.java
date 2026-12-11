package com.orderplatform.order_service.api.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderResponse(
		UUID id,
		UUID customerId,
		String currency,
		String status,
		String totalAmount,
		Instant createdAt,
		List<OrderItemResponse> items
) {

	public OrderResponse {
		items = List.copyOf(items);
	}

}
