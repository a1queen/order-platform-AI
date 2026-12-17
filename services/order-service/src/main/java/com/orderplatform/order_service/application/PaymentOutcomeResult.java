package com.orderplatform.order_service.application;

import java.util.UUID;

public sealed interface PaymentOutcomeResult
		permits PaymentOutcomeResult.Applied,
		PaymentOutcomeResult.SkippedDuplicateEvent,
		PaymentOutcomeResult.SkippedSameOutcome,
		PaymentOutcomeResult.SkippedLateFailure {

	record Applied(UUID eventId, UUID orderId, PaymentOutcome outcome) implements PaymentOutcomeResult {
	}

	record SkippedDuplicateEvent(UUID eventId, UUID orderId) implements PaymentOutcomeResult {
	}

	record SkippedSameOutcome(UUID eventId, UUID orderId, PaymentOutcome outcome) implements PaymentOutcomeResult {
	}

	record SkippedLateFailure(UUID eventId, UUID orderId) implements PaymentOutcomeResult {
	}

}