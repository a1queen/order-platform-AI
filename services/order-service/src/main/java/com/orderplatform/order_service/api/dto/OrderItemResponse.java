package com.orderplatform.order_service.api.dto;

import java.util.UUID;

public record OrderItemResponse(
		UUID productId,
		int quantity,
		String unitPrice
) {
}
