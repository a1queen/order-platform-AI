package com.orderplatform.payment_service.api.dto;

import java.time.Instant;
import java.util.UUID;

public record PaymentResponse(
		UUID id,
		UUID orderId,
		String amount,
		String currency,
		String status,
		String provider,
		String providerReference,
		String failureReason,
		Instant createdAt,
		Instant updatedAt
) {
}
