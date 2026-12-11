package com.orderplatform.order_service.application.port;

import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.domain.Order;

public interface OrderRepository {

	Optional<Order> findById(UUID id);

	Optional<StoredOrder> findByIdempotencyKey(String idempotencyKey);

	/**
	 * Persists a newly created order along with its idempotency key and canonical request hash.
	 * <p>
	 * This operation runs in its own isolated transaction. Callers must <strong>not</strong> invoke
	 * it inside an active surrounding transaction: a PostgreSQL unique-constraint violation aborts
	 * the current database transaction and breaks catch-and-recover handling if an outer transaction
	 * is active.
	 *
	 * @throws DuplicateIdempotencyKeyException if an order with the given {@code idempotencyKey} already exists
	 */
	void insert(Order order, String idempotencyKey, String requestHash);

}
