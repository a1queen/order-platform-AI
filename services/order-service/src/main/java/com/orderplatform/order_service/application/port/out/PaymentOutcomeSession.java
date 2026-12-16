package com.orderplatform.order_service.application.port.out;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;

public interface PaymentOutcomeSession {

	boolean recordProcessedEvent(UUID eventId, UUID orderId, String eventType, Instant processedAt);

	Optional<OrderSnapshot> findOrderForUpdate(UUID orderId);

	void updateOrderStatus(UUID orderId, OrderStatus expectedStatus, OrderStatus status, Instant updatedAt);

	record OrderSnapshot(String currency, BigDecimal totalAmount, OrderStatus status) {
	}

}