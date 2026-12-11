package com.orderplatform.order_service.application;

import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.domain.Order;

public class GetOrderService {

	private final OrderRepository orderRepository;

	public GetOrderService(OrderRepository orderRepository) {
		this.orderRepository = Objects.requireNonNull(orderRepository, "orderRepository must not be null");
	}

	public Order getById(UUID orderId) {
		Objects.requireNonNull(orderId, "orderId must not be null");
		return orderRepository.findById(orderId)
				.orElseThrow(() -> new OrderNotFoundException(orderId));
	}

}
