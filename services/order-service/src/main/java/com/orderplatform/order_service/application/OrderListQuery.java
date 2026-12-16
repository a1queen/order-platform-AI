package com.orderplatform.order_service.application;

import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;

public record OrderListQuery(UUID customerId, OrderStatus status, int limit, OrderCursor cursor) {

	public static final int DEFAULT_LIMIT = 20;
	public static final int MIN_LIMIT = 1;
	public static final int MAX_LIMIT = 100;

	public OrderListQuery {
		if (limit < MIN_LIMIT || limit > MAX_LIMIT) {
			throw new IllegalArgumentException("limit must be between " + MIN_LIMIT + " and " + MAX_LIMIT);
		}
	}

}