package com.orderplatform.order_service.api.dto;

import java.math.BigDecimal;
import java.util.UUID;

import com.orderplatform.order_service.api.validation.ValidMonetaryAmount;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public record CreateOrderItemRequest(
		@NotNull(message = "must not be null")
		UUID productId,

		@NotNull(message = "must not be null")
		@Positive(message = "must be greater than 0")
		Integer quantity,

		@NotNull(message = "must not be null")
		@ValidMonetaryAmount
		BigDecimal unitPrice
) {
}
