package com.orderplatform.order_service.application;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;

final class InMemoryOrderRepository implements OrderRepository {

	private final Map<UUID, Order> byId = new HashMap<>();
	private final Map<String, StoredOrder> byIdempotencyKey = new HashMap<>();
	private int interactionCount;

	@Override
	public Optional<Order> findById(UUID id) {
		interactionCount++;
		return Optional.ofNullable(byId.get(id));
	}

	@Override
	public Optional<StoredOrder> findByIdempotencyKey(String idempotencyKey) {
		interactionCount++;
		return Optional.ofNullable(byIdempotencyKey.get(idempotencyKey));
	}

	@Override
	public void insert(Order order, String idempotencyKey, String requestHash) {
		interactionCount++;
		if (byIdempotencyKey.containsKey(idempotencyKey)) {
			throw new DuplicateIdempotencyKeyException(idempotencyKey, null);
		}
		byId.put(order.id(), order);
		byIdempotencyKey.put(idempotencyKey, new StoredOrder(order, requestHash));
	}

	int interactionCount() {
		return interactionCount;
	}

	int size() {
		return byId.size();
	}

}
