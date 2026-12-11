package com.orderplatform.order_service.api;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Objects;

import com.orderplatform.order_service.api.dto.OrderItemResponse;
import com.orderplatform.order_service.api.dto.OrderResponse;
import com.orderplatform.order_service.domain.MonetaryAmount;
import com.orderplatform.order_service.domain.Order;

public final class OrderResponseMapper {

	private OrderResponseMapper() {
	}

	public static OrderResponse toResponse(Order order) {
		Objects.requireNonNull(order, "order must not be null");
		List<OrderItemResponse> items = order.items().stream()
				.map(item -> new OrderItemResponse(
						item.productId(),
						item.quantity(),
						formatMoney(item.unitPrice())
				))
				.toList();

		return new OrderResponse(
				order.id(),
				order.customerId(),
				order.currency(),
				order.status().name(),
				formatMoney(order.totalAmount()),
				order.createdAt(),
				items
		);
	}

	private static String formatMoney(BigDecimal amount) {
		return amount.setScale(MonetaryAmount.MAX_SCALE, RoundingMode.UNNECESSARY).toPlainString();
	}

}
