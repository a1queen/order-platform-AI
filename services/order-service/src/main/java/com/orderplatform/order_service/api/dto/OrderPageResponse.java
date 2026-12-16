package com.orderplatform.order_service.api.dto;

import java.util.List;

public record OrderPageResponse(
		List<OrderResponse> orders,
		String nextCursor,
		boolean hasMore
) {

	public OrderPageResponse {
		orders = List.copyOf(orders);
	}

}