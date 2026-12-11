package com.orderplatform.order_service.application;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiConsumer;

import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;

final class InMemoryOrderRepository implements OrderRepository {

	private final Map<UUID, Order> byId = new HashMap<>();
	private final Map<String, StoredOrder> byIdempotencyKey = new HashMap<>();
	private final List<OrderCreatedEvent> outboxEvents = new ArrayList<>();
	private BiConsumer<String, InMemoryOrderRepository> beforeInsertHook;
	private int interactionCount;
	private int insertCount;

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
	public void insert(Order order, String idempotencyKey, String requestHash, OrderCreatedEvent event) {
		Objects.requireNonNull(event, "event must not be null");
		interactionCount++;
		insertCount++;
		if (beforeInsertHook != null) {
			BiConsumer<String, InMemoryOrderRepository> hook = beforeInsertHook;
			beforeInsertHook = null;
			hook.accept(idempotencyKey, this);
		}
		if (byIdempotencyKey.containsKey(idempotencyKey)) {
			throw new DuplicateIdempotencyKeyException(idempotencyKey, null);
		}
		putDirectly(order, idempotencyKey, requestHash);
		outboxEvents.add(event);
	}

	void onNextInsert(BiConsumer<String, InMemoryOrderRepository> hook) {
		this.beforeInsertHook = hook;
	}

	void putDirectly(Order order, String idempotencyKey, String requestHash) {
		byId.put(order.id(), order);
		byIdempotencyKey.put(idempotencyKey, new StoredOrder(order, requestHash));
	}

	List<OrderCreatedEvent> outboxEvents() {
		return List.copyOf(outboxEvents);
	}

	int interactionCount() {
		return interactionCount;
	}

	int insertCount() {
		return insertCount;
	}

	int size() {
		return byId.size();
	}

}
