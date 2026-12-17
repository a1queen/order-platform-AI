package com.orderplatform.order_service.api;

import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.api.dto.CreateOrderRequest;
import com.orderplatform.order_service.api.dto.OrderPageResponse;
import com.orderplatform.order_service.api.dto.OrderResponse;
import com.orderplatform.order_service.api.pagination.OrderCursorCodec;
import com.orderplatform.order_service.application.CreateOrderCommand;
import com.orderplatform.order_service.application.CreateOrderResult;
import com.orderplatform.order_service.application.CreateOrderService;
import com.orderplatform.order_service.application.GetOrderService;
import com.orderplatform.order_service.application.ListOrdersService;
import com.orderplatform.order_service.application.OrderCursor;
import com.orderplatform.order_service.application.OrderListQuery;
import com.orderplatform.order_service.application.OrderPage;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderStatus;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

	public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";

	private final CreateOrderService createOrderService;
	private final GetOrderService getOrderService;
	private final ListOrdersService listOrdersService;
	private final OrderCursorCodec orderCursorCodec;

	public OrderController(
			CreateOrderService createOrderService,
			GetOrderService getOrderService,
			ListOrdersService listOrdersService,
			OrderCursorCodec orderCursorCodec
	) {
		this.createOrderService = Objects.requireNonNull(createOrderService, "createOrderService must not be null");
		this.getOrderService = Objects.requireNonNull(getOrderService, "getOrderService must not be null");
		this.listOrdersService = Objects.requireNonNull(listOrdersService, "listOrdersService must not be null");
		this.orderCursorCodec = Objects.requireNonNull(orderCursorCodec, "orderCursorCodec must not be null");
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
			case CreateOrderResult.Replayed(var order) -> ResponseEntity
					.ok(OrderResponseMapper.toResponse(order));
		};
	}

	@GetMapping
	public ResponseEntity<OrderPageResponse> listOrders(
			@RequestParam(name = "customerId", required = false) UUID customerId,
			@RequestParam(name = "status", required = false) OrderStatus status,
			@RequestParam(name = "limit", defaultValue = "" + OrderListQuery.DEFAULT_LIMIT)
			@Min(value = OrderListQuery.MIN_LIMIT, message = "must be at least " + OrderListQuery.MIN_LIMIT)
			@Max(value = OrderListQuery.MAX_LIMIT, message = "must be at most " + OrderListQuery.MAX_LIMIT)
			int limit,
			@RequestParam(name = "cursor", required = false) String cursor
	) {
		OrderCursor boundary = (cursor == null) ? null : orderCursorCodec.decode(cursor);
		OrderPage page = listOrdersService.listOrders(new OrderListQuery(customerId, status, limit, boundary));
		String nextCursor = (page.nextCursor() == null) ? null : orderCursorCodec.encode(page.nextCursor());
		List<OrderResponse> orders = page.orders().stream()
				.map(OrderResponseMapper::toResponse)
				.toList();
		return ResponseEntity.ok(new OrderPageResponse(orders, nextCursor, page.hasMore()));
	}

	@GetMapping("/{id}")
	public ResponseEntity<OrderResponse> getOrder(@PathVariable("id") UUID id) {
		Order order = getOrderService.getById(id);
		return ResponseEntity.ok(OrderResponseMapper.toResponse(order));
	}

}
