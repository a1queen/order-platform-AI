package com.orderplatform.order_service.api;

import java.net.URI;
import java.util.List;
import java.util.Objects;

import com.orderplatform.order_service.api.dto.CreateOrderRequest;
import com.orderplatform.order_service.api.dto.OrderResponse;
import com.orderplatform.order_service.application.CreateOrderCommand;
import com.orderplatform.order_service.application.CreateOrderResult;
import com.orderplatform.order_service.application.CreateOrderService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

	public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

	private final CreateOrderService createOrderService;

	public OrderController(CreateOrderService createOrderService) {
		this.createOrderService = Objects.requireNonNull(createOrderService, "createOrderService must not be null");
	}

	@PostMapping
	public ResponseEntity<OrderResponse> createOrder(
			@RequestHeader(IDEMPOTENCY_KEY_HEADER)
			@NotBlank(message = "must not be blank")
			@Size(
					max = CreateOrderService.MAX_IDEMPOTENCY_KEY_LENGTH,
					message = "must contain at most " + CreateOrderService.MAX_IDEMPOTENCY_KEY_LENGTH + " characters"
			)
			String idempotencyKey,
			@Valid @RequestBody CreateOrderRequest request
	) {
		List<CreateOrderCommand.Item> commandItems = request.items().stream()
				.map(item -> new CreateOrderCommand.Item(item.productId(), item.quantity(), item.unitPrice()))
				.toList();

		CreateOrderCommand command = new CreateOrderCommand(
				idempotencyKey,
				request.customerId(),
				request.currency(),
				commandItems
		);

		CreateOrderResult result = createOrderService.create(command);
		return switch (result) {
			case CreateOrderResult.Created(var order) -> ResponseEntity
					.created(URI.create("/api/v1/orders/" + order.id()))
					.body(OrderResponseMapper.toResponse(order));
		};
	}

}
