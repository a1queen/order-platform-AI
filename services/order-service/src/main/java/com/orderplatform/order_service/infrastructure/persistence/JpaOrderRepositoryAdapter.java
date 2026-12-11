package com.orderplatform.order_service.infrastructure.persistence;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderItem;
import org.hibernate.exception.ConstraintViolationException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JpaOrderRepositoryAdapter implements OrderRepository {

	static final String IDEMPOTENCY_KEY_CONSTRAINT = "uk_orders_idempotency_key";

	private final SpringDataOrderRepository repository;

	JpaOrderRepositoryAdapter(SpringDataOrderRepository repository) {
		this.repository = Objects.requireNonNull(repository, "repository must not be null");
	}

	@Override
	@Transactional(readOnly = true)
	public Optional<Order> findById(UUID id) {
		Objects.requireNonNull(id, "id must not be null");
		return repository.findById(id).map(JpaOrderRepositoryAdapter::toDomain);
	}

	@Override
	@Transactional(readOnly = true)
	public Optional<StoredOrder> findByIdempotencyKey(String idempotencyKey) {
		Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
		return repository.findByIdempotencyKey(idempotencyKey)
				.map(entity -> new StoredOrder(toDomain(entity), entity.getRequestHash()));
	}

	@Override
	@Transactional(propagation = Propagation.REQUIRES_NEW)
	public void insert(Order order, String idempotencyKey, String requestHash) {
		Objects.requireNonNull(order, "order must not be null");
		Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
		Objects.requireNonNull(requestHash, "requestHash must not be null");

		OrderJpaEntity entity = toEntity(order, idempotencyKey, requestHash);
		try {
			repository.saveAndFlush(entity);
		}
		catch (DataIntegrityViolationException ex) {
			if (isIdempotencyKeyViolation(ex)) {
				throw new DuplicateIdempotencyKeyException(idempotencyKey, ex);
			}
			throw ex;
		}
	}

	private static OrderJpaEntity toEntity(Order order, String idempotencyKey, String requestHash) {
		List<OrderItemEmbeddable> itemEntities = order.items().stream()
				.map(item -> new OrderItemEmbeddable(item.productId(), item.quantity(), item.unitPrice()))
				.toList();

		return new OrderJpaEntity(
				order.id(),
				order.customerId(),
				order.currency(),
				order.status(),
				order.totalAmount(),
				idempotencyKey,
				requestHash,
				order.createdAt(),
				itemEntities
		);
	}

	private static Order toDomain(OrderJpaEntity entity) {
		List<OrderItem> items = entity.getItems().stream()
				.map(item -> new OrderItem(item.getProductId(), item.getQuantity(), item.getUnitPrice()))
				.toList();

		return Order.restore(
				entity.getId(),
				entity.getCustomerId(),
				entity.getCurrency(),
				entity.getStatus(),
				entity.getTotalAmount(),
				entity.getCreatedAt(),
				items
		);
	}

	private static boolean isIdempotencyKeyViolation(Throwable ex) {
		Throwable current = ex;
		while (current != null) {
			if (current instanceof ConstraintViolationException cve) {
				String constraintName = cve.getConstraintName();
				if (constraintName != null) {
					String normalized = constraintName.toLowerCase(Locale.ROOT);
					if (normalized.equals(IDEMPOTENCY_KEY_CONSTRAINT)
							|| normalized.endsWith("." + IDEMPOTENCY_KEY_CONSTRAINT)) {
						return true;
					}
				}
			}
			current = current.getCause();
		}
		return false;
	}

}
