package com.orderplatform.order_service.application;

import java.util.Objects;

import com.orderplatform.order_service.domain.Order;

public sealed interface CreateOrderResult
		permits CreateOrderResult.Created, CreateOrderResult.Replayed {

	Order order();

	record Created(Order order) implements CreateOrderResult {

		public Created {
			Objects.requireNonNull(order, "order must not be null");
		}

	}

	record Replayed(Order order) implements CreateOrderResult {

		public Replayed {
			Objects.requireNonNull(order, "order must not be null");
		}

	}

}
