package com.orderplatform.order_service.application;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderValidationException;
import com.orderplatform.order_service.domain.ValidationViolation;

public class CreateOrderService {

	public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

	private static final int MAX_INSERT_ATTEMPTS = 2;

	private final OrderRepository orderRepository;
	private final OrderRequestHasher requestHasher;
	private final Clock clock;

	public CreateOrderService(
			OrderRepository orderRepository,
			OrderRequestHasher requestHasher,
			Clock clock
	) {
		this.orderRepository = Objects.requireNonNull(orderRepository, "orderRepository must not be null");
		this.requestHasher = Objects.requireNonNull(requestHasher, "requestHasher must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	public CreateOrderResult create(CreateOrderCommand command) {
		Objects.requireNonNull(command, "command must not be null");

		Order order = validateAndCreateOrder(command);
		String requestHash = requestHasher.hash(order);
		String idempotencyKey = command.idempotencyKey();

		for (int attempt = 1; attempt <= MAX_INSERT_ATTEMPTS; attempt++) {
			Optional<StoredOrder> existing = orderRepository.findByIdempotencyKey(idempotencyKey);
			if (existing.isPresent()) {
				return resolveExisting(idempotencyKey, requestHash, existing.get());
			}

			OrderCreatedEvent event = OrderCreatedEvent.from(UUID.randomUUID(), order);
			try {
				orderRepository.insert(order, idempotencyKey, requestHash, event);
				return new CreateOrderResult.Created(order);
			}
			catch (DuplicateIdempotencyKeyException ex) {
				Optional<StoredOrder> winner = orderRepository.findByIdempotencyKey(idempotencyKey);
				if (winner.isPresent()) {
					return resolveExisting(idempotencyKey, requestHash, winner.get());
				}
			}
		}

		throw new IllegalStateException(
				"Failed to resolve order after duplicate idempotency key collision for key length "
						+ idempotencyKey.length()
		);
	}

	private static CreateOrderResult resolveExisting(
			String idempotencyKey,
			String requestHash,
			StoredOrder existing
	) {
		if (existing.requestHash().equals(requestHash)) {
			return new CreateOrderResult.Replayed(existing.order());
		}
		throw new IdempotencyKeyConflictException(idempotencyKey);
	}

	private Order validateAndCreateOrder(CreateOrderCommand command) {
		List<ValidationViolation> violations = new ArrayList<>();
		validateIdempotencyKey(command.idempotencyKey(), violations);

		List<Order.ItemSpec> itemSpecs = (command.items() == null)
				? null
				: command.items().stream()
						.map(item -> (item == null)
								? null
								: new Order.ItemSpec(item.productId(), item.quantity(), item.unitPrice()))
						.toList();

		Order order = null;
		try {
			order = Order.create(command.customerId(), command.currency(), itemSpecs, clock);
		}
		catch (OrderValidationException ex) {
			violations.addAll(ex.getViolations());
		}

		if (!violations.isEmpty()) {
			throw new OrderValidationException(violations);
		}

		return order;
	}

	private static void validateIdempotencyKey(String idempotencyKey, List<ValidationViolation> violations) {
		if (idempotencyKey == null || idempotencyKey.isBlank()) {
			violations.add(new ValidationViolation("Idempotency-Key", "must not be blank"));
		}
		else if (idempotencyKey.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
			violations.add(new ValidationViolation(
					"Idempotency-Key",
					"must contain at most " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters"
			));
		}
	}

}
