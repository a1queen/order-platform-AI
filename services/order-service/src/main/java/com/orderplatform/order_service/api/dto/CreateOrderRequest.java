package com.orderplatform.order_service.api.dto;

import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.api.validation.ValidCurrency;
import com.orderplatform.order_service.domain.Order;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record CreateOrderRequest(
		@NotNull(message = "must not be null")
		UUID customerId,

		@NotNull(message = "must not be null")
		@ValidCurrency
		String currency,

		@NotEmpty(message = "must not be empty")
		@Size(max = Order.MAX_ITEMS, message = "must contain at most " + Order.MAX_ITEMS + " items")
		List<@NotNull(message = "must not be null") @Valid CreateOrderItemRequest> items
) {
}
