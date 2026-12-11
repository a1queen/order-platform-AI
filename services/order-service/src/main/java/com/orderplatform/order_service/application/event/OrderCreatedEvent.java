package com.orderplatform.order_service.application.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.domain.MonetaryAmount;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderStatus;

public record OrderCreatedEvent(
		UUID eventId,
		String eventType,
		int schemaVersion,
		Instant occurredAt,
		String aggregateType,
		UUID aggregateId,
		Payload payload
) {

	public static final String EVENT_TYPE = "order.created";
	public static final int SCHEMA_VERSION = 1;
	public static final String AGGREGATE_TYPE = "Order";

	public OrderCreatedEvent {
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(eventType, "eventType must not be null");
		if (eventType.isBlank()) {
			throw new IllegalArgumentException("eventType must not be blank");
		}
		if (schemaVersion < 1) {
			throw new IllegalArgumentException("schemaVersion must be at least 1");
		}
		occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null")
				.truncatedTo(ChronoUnit.MICROS);
		Objects.requireNonNull(aggregateType, "aggregateType must not be null");
		if (aggregateType.isBlank()) {
			throw new IllegalArgumentException("aggregateType must not be blank");
		}
		Objects.requireNonNull(aggregateId, "aggregateId must not be null");
		Objects.requireNonNull(payload, "payload must not be null");
	}

	public static OrderCreatedEvent from(UUID eventId, Order order) {
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(order, "order must not be null");

		List<Item> items = order.items().stream()
				.map(item -> new Item(item.productId(), item.quantity(), item.unitPrice()))
				.toList();

		Payload payload = new Payload(
				order.id(),
				order.customerId(),
				order.currency(),
				order.totalAmount(),
				order.status(),
				items
		);

		return new OrderCreatedEvent(
				eventId,
				EVENT_TYPE,
				SCHEMA_VERSION,
				order.createdAt(),
				AGGREGATE_TYPE,
				order.id(),
				payload
		);
	}

	public record Payload(
			UUID orderId,
			UUID customerId,
			String currency,
			BigDecimal totalAmount,
			OrderStatus status,
			List<Item> items
	) {

		public Payload {
			Objects.requireNonNull(orderId, "orderId must not be null");
			Objects.requireNonNull(customerId, "customerId must not be null");
			Objects.requireNonNull(currency, "currency must not be null");
			if (!Order.isValidCurrency(currency)) {
				throw new IllegalArgumentException("Invalid currency code: " + currency);
			}
			totalAmount = MonetaryAmount.normalize(totalAmount);
			Objects.requireNonNull(status, "status must not be null");
			Objects.requireNonNull(items, "items must not be null");
			if (items.isEmpty()) {
				throw new IllegalArgumentException("items must not be empty");
			}
			items = List.copyOf(items);
		}

	}

	public record Item(
			UUID productId,
			int quantity,
			BigDecimal unitPrice
	) {

		public Item {
			Objects.requireNonNull(productId, "productId must not be null");
			if (quantity <= 0) {
				throw new IllegalArgumentException("quantity must be greater than 0");
			}
			unitPrice = MonetaryAmount.normalize(unitPrice);
		}

	}

}
