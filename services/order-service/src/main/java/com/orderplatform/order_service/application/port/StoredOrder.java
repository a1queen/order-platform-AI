package com.orderplatform.order_service.application.port;

import java.util.Objects;

import com.orderplatform.order_service.domain.Order;

public record StoredOrder(Order order, String requestHash) {

	public StoredOrder {
		Objects.requireNonNull(order, "order must not be null");
		Objects.requireNonNull(requestHash, "requestHash must not be null");
	}

}
