package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import com.orderplatform.order_service.application.PaymentOutcome;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import com.orderplatform.order_service.application.PaymentOutcomeResult;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentOutcomeKafkaConsumerTest {

	private static final String EVENT_ID = "10000000-0000-4000-8000-000000000001";
	private static final String ORDER_ID = "99999999-8888-7777-6666-555555555555";
	private static final String PAYMENT_ID = "20000000-0000-4000-8000-000000000001";
	private static final String EVENT_JSON = """
			{
			  "eventId": "%s",
			  "eventType": "payment.succeeded",
			  "schemaVersion": 1,
			  "occurredAt": "2026-05-01T12:35:01.654321Z",
			  "aggregateId": "%s",
			  "payload": {
			    "paymentId": "%s",
			    "orderId": "%s",
			    "amount": "0.0042",
			    "currency": "PLN",
			    "provider": "BLIK",
			    "providerReference": "provider-reference",
			    "status": "SUCCEEDED"
			  }
			}
			""".formatted(EVENT_ID, ORDER_ID, PAYMENT_ID, ORDER_ID);
	private static final String FAILED_EVENT_JSON = EVENT_JSON
			.replace("payment.succeeded", "payment.failed")
			.replace("\"status\": \"SUCCEEDED\"", "\"status\": \"FAILED\"")
			.replace("\"providerReference\": \"provider-reference\",", "\"providerReference\": \"provider-reference\",\n    \"failureReason\": \"provider-declined\",");

	@ParameterizedTest
	@MethodSource("handlingResults")
	void sendsSupportedPaymentEventsToTheB0Handler(PaymentOutcomeResult result) {
		PaymentOutcomeHandler handler = mock(PaymentOutcomeHandler.class);
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenReturn(result);
		PaymentOutcomeKafkaConsumer consumer = new PaymentOutcomeKafkaConsumer(
				new PaymentOutcomeEventV1Validator(), handler
		);

		consumer.onPaymentOutcome(record("payment.succeeded", EVENT_JSON));

		verify(handler).handle(new PaymentOutcomeCommand(
				java.util.UUID.fromString(EVENT_ID),
				java.util.UUID.fromString(ORDER_ID),
				java.util.UUID.fromString(PAYMENT_ID),
				PaymentOutcome.SUCCEEDED,
				new java.math.BigDecimal("0.0042"),
				"PLN",
				java.time.Instant.parse("2026-05-01T12:35:01.654321Z")
		));
	}

	@Test
	void acknowledgesLateFailureNoOpResult() {
		PaymentOutcomeHandler handler = mock(PaymentOutcomeHandler.class);
		when(handler.handle(any(PaymentOutcomeCommand.class))).thenReturn(
				new PaymentOutcomeResult.SkippedLateFailure(
						java.util.UUID.fromString(EVENT_ID),
						java.util.UUID.fromString(ORDER_ID)
				)
		);
		PaymentOutcomeKafkaConsumer consumer = new PaymentOutcomeKafkaConsumer(
				new PaymentOutcomeEventV1Validator(), handler
		);

		consumer.onPaymentOutcome(record("payment.failed", FAILED_EVENT_JSON));

		verify(handler).handle(any(PaymentOutcomeCommand.class));
	}

	@Test
	void skipsUnknownEventTypesWithoutCallingTheHandler() {
		PaymentOutcomeHandler handler = mock(PaymentOutcomeHandler.class);
		PaymentOutcomeKafkaConsumer consumer = new PaymentOutcomeKafkaConsumer(
				new PaymentOutcomeEventV1Validator(), handler
		);

		consumer.onPaymentOutcome(record("payment.refunded", "not-json"));

		verify(handler, never()).handle(any(PaymentOutcomeCommand.class));
	}

	@Test
	void sanitizesHandlerFailuresBeforeTheyReachKafkaErrorHandling() {
		PaymentOutcomeHandler handler = mock(PaymentOutcomeHandler.class);
		when(handler.handle(any(PaymentOutcomeCommand.class)))
				.thenThrow(new IllegalStateException("PAYLOAD_VALUE_SECRET_84729"));
		PaymentOutcomeKafkaConsumer consumer = new PaymentOutcomeKafkaConsumer(
				new PaymentOutcomeEventV1Validator(), handler
		);

		org.assertj.core.api.Assertions.assertThatThrownBy(() -> consumer.onPaymentOutcome(record("payment.succeeded", EVENT_JSON)))
				.isInstanceOf(PaymentOutcomeProcessingException.class)
				.hasMessage("Payment outcome processing failed: PAYMENT_OUTCOME_HANDLER_FAILURE")
				.hasNoCause();
	}

	@Test
	void activationIsConditionalOnTheProductionConsumerProperty() {
		ConditionalOnProperty condition = PaymentOutcomeKafkaConsumer.class.getAnnotation(ConditionalOnProperty.class);

		assertThat(condition).isNotNull();
		assertThat(condition.prefix()).isEqualTo("order.kafka.payment-outcome-consumer");
		assertThat(condition.name()).containsExactly("enabled");
		assertThat(condition.havingValue()).isEqualTo("true");
	}

	private static Stream<PaymentOutcomeResult> handlingResults() {
		java.util.UUID eventId = java.util.UUID.fromString(EVENT_ID);
		java.util.UUID orderId = java.util.UUID.fromString(ORDER_ID);
		return Stream.of(
				new PaymentOutcomeResult.Applied(eventId, orderId, PaymentOutcome.SUCCEEDED),
				new PaymentOutcomeResult.SkippedDuplicateEvent(eventId, orderId),
				new PaymentOutcomeResult.SkippedSameOutcome(eventId, orderId, PaymentOutcome.SUCCEEDED)
		);
	}

	private static ConsumerRecord<String, String> record(String eventType, String value) {
		ConsumerRecord<String, String> record = new ConsumerRecord<>("payment.events", 1, 4L, ORDER_ID, value);
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, EVENT_ID.getBytes(StandardCharsets.UTF_8));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
		record.headers().add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, "1".getBytes(StandardCharsets.UTF_8));
		return record;
	}

}