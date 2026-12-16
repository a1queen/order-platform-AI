package com.orderplatform.order_service.application;

import java.util.Objects;

import com.orderplatform.order_service.application.port.OrderQueryPort;

public class ListOrdersService {

	private final OrderQueryPort orderQueryPort;

	public ListOrdersService(OrderQueryPort orderQueryPort) {
		this.orderQueryPort = Objects.requireNonNull(orderQueryPort, "orderQueryPort must not be null");
	}

	public OrderPage listOrders(OrderListQuery query) {
		return orderQueryPort.findPage(Objects.requireNonNull(query, "query must not be null"));
	}

}