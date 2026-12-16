package com.orderplatform.order_service.application;

import java.util.List;
import java.util.Objects;

import com.orderplatform.order_service.domain.Order;

public record OrderPage(List<Order> orders, boolean hasMore) {

	public OrderPage {
		orders = List.copyOf(Objects.requireNonNull(orders, "orders must not be null"));
		if (hasMore && orders.isEmpty()) {
			throw new IllegalArgumentException("a page with more results must contain at least one order");
		}
	}

	public OrderCursor nextCursor() {
		if (!hasMore) {
			return null;
		}
		Order lastOrder = orders.get(orders.size() - 1);
		return new OrderCursor(lastOrder.createdAt(), lastOrder.id());
	}

}