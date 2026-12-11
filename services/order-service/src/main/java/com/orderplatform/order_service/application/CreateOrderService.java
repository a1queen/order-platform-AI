package com.orderplatform.order_service.application;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderValidationException;
import com.orderplatform.order_service.domain.ValidationViolation;

public class CreateOrderService {

	public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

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

		orderRepository.insert(order, command.idempotencyKey(), requestHash);
		return new CreateOrderResult.Created(order);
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
