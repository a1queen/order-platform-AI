package com.orderplatform.payment_service.application.port.out;

import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProcessedEventTest {

	private static final UUID EVENT_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final UUID ORDER_ID = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
	private static final Instant RAW_TIMESTAMP = Instant.parse("2026-04-12T12:00:00.987654321Z");
	private static final Instant EXPECTED_TRUNCATED = Instant.parse("2026-04-12T12:00:00.987654Z");

	@Test
	void constructsValidProcessedEventAndTruncatesProcessedAtToMicroseconds() {
		ProcessedEvent event = ProcessedEvent.orderCreated(EVENT_ID, ORDER_ID, RAW_TIMESTAMP);

		assertThat(event.eventId()).isEqualTo(EVENT_ID);
		assertThat(event.orderId()).isEqualTo(ORDER_ID);
		assertThat(event.eventType()).isEqualTo("order.created");
		assertThat(event.processedAt()).isEqualTo(EXPECTED_TRUNCATED);
	}

	@Test
	void rejectsInvalidProcessedEventFields() {
		assertThatThrownBy(() -> ProcessedEvent.of(null, ORDER_ID, "order.created", RAW_TIMESTAMP))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("eventId");

		assertThatThrownBy(() -> ProcessedEvent.of(EVENT_ID, null, "order.created", RAW_TIMESTAMP))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("orderId");

		assertThatThrownBy(() -> ProcessedEvent.of(EVENT_ID, ORDER_ID, null, RAW_TIMESTAMP))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("eventType");

		assertThatThrownBy(() -> ProcessedEvent.of(EVENT_ID, ORDER_ID, "   ", RAW_TIMESTAMP))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("eventType");

		assertThatThrownBy(() -> ProcessedEvent.of(EVENT_ID, ORDER_ID, " order.created ", RAW_TIMESTAMP))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("whitespace");

		assertThatThrownBy(() -> ProcessedEvent.of(
				EVENT_ID,
				ORDER_ID,
				"e".repeat(ProcessedEvent.MAX_EVENT_TYPE_LENGTH + 1),
				RAW_TIMESTAMP
		))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("128");

		assertThatThrownBy(() -> ProcessedEvent.of(EVENT_ID, ORDER_ID, "order.created", null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("processedAt");
	}

	@Test
	void duplicatePersistenceExceptionsCarryConflictIdentifiers() {
		RuntimeException rootCause = new RuntimeException("SQLState 23505");

		DuplicateOrderPaymentException duplicateOrder = new DuplicateOrderPaymentException(ORDER_ID, rootCause);
		assertThat(duplicateOrder.orderId()).isEqualTo(ORDER_ID);
		assertThat(duplicateOrder).hasCause(rootCause);

		DuplicateProcessedEventException duplicateEvent = new DuplicateProcessedEventException(EVENT_ID, rootCause);
		assertThat(duplicateEvent.eventId()).isEqualTo(EVENT_ID);
		assertThat(duplicateEvent).hasCause(rootCause);

		assertThatThrownBy(() -> new DuplicateOrderPaymentException(null))
				.isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> new DuplicateProcessedEventException(null))
				.isInstanceOf(NullPointerException.class);
	}

}
