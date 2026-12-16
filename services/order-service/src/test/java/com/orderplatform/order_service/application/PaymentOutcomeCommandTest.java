package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

class PaymentOutcomeCommandTest {

	private static final UUID EVENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PAYMENT_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final PaymentOutcome OUTCOME = PaymentOutcome.SUCCEEDED;
	private static final BigDecimal AMOUNT = new BigDecimal("49.99");
	private static final String CURRENCY = "PLN";
	private static final Instant OCCURRED_AT = Instant.parse("2026-05-01T12:00:00Z");

	@Test
	void rejectsNullForEveryComponent() {
		assertThatNullPointerException().isThrownBy(() -> command(null, ORDER_ID, PAYMENT_ID, OUTCOME, AMOUNT, CURRENCY, OCCURRED_AT))
				.withMessage("eventId");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, null, PAYMENT_ID, OUTCOME, AMOUNT, CURRENCY, OCCURRED_AT))
				.withMessage("orderId");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, ORDER_ID, null, OUTCOME, AMOUNT, CURRENCY, OCCURRED_AT))
				.withMessage("paymentId");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, ORDER_ID, PAYMENT_ID, null, AMOUNT, CURRENCY, OCCURRED_AT))
				.withMessage("outcome");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, ORDER_ID, PAYMENT_ID, OUTCOME, null, CURRENCY, OCCURRED_AT))
				.withMessage("amount");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, ORDER_ID, PAYMENT_ID, OUTCOME, AMOUNT, null, OCCURRED_AT))
				.withMessage("currency");
		assertThatNullPointerException().isThrownBy(() -> command(EVENT_ID, ORDER_ID, PAYMENT_ID, OUTCOME, AMOUNT, CURRENCY, null))
				.withMessage("occurredAt");
	}

	@Test
	void validCommandRetainsAllComponentValues() {
		PaymentOutcomeCommand expected = new PaymentOutcomeCommand(
				EVENT_ID, ORDER_ID, PAYMENT_ID, OUTCOME, AMOUNT, CURRENCY, OCCURRED_AT
		);
		PaymentOutcomeCommand actual = command(EVENT_ID, ORDER_ID, PAYMENT_ID, OUTCOME, AMOUNT, CURRENCY, OCCURRED_AT);

		assertThat(actual).isEqualTo(expected);
		assertThat(actual.eventId()).isEqualTo(EVENT_ID);
		assertThat(actual.orderId()).isEqualTo(ORDER_ID);
		assertThat(actual.paymentId()).isEqualTo(PAYMENT_ID);
		assertThat(actual.outcome()).isEqualTo(OUTCOME);
		assertThat(actual.amount()).isEqualTo(AMOUNT);
		assertThat(actual.currency()).isEqualTo(CURRENCY);
		assertThat(actual.occurredAt()).isEqualTo(OCCURRED_AT);
	}

	@Test
	void paymentOutcomeResultPermitsExactlyTheFourSpecifiedRecords() {
		assertThat(PaymentOutcomeResult.class.getPermittedSubclasses()).containsExactlyInAnyOrder(
				PaymentOutcomeResult.Applied.class,
				PaymentOutcomeResult.SkippedDuplicateEvent.class,
				PaymentOutcomeResult.SkippedSameOutcome.class,
				PaymentOutcomeResult.SkippedLateFailure.class
		);
	}

	@Test
	void exceptionMessagesDoNotContainRawAmountOrCurrencyValues() {
		OrderNotFoundForPaymentEventException notFoundException =
				new OrderNotFoundForPaymentEventException(ORDER_ID);
		OrderPaymentMismatchException mismatchException =
				new OrderPaymentMismatchException(ORDER_ID, PaymentMismatchReason.AMOUNT);
		InvalidOrderStateTransitionException invalidTransitionException =
				new InvalidOrderStateTransitionException(ORDER_ID, OrderStatus.CREATED, OUTCOME);

		assertThat(notFoundException.getMessage()).doesNotContain(AMOUNT.toString(), CURRENCY);
		assertThat(mismatchException.getMessage()).doesNotContain(AMOUNT.toString(), CURRENCY);
		assertThat(invalidTransitionException.getMessage()).doesNotContain(AMOUNT.toString(), CURRENCY);

		assertThat(notFoundException.orderId()).isEqualTo(ORDER_ID);
		assertThat(mismatchException.orderId()).isEqualTo(ORDER_ID);
		assertThat(mismatchException.reason()).isEqualTo(PaymentMismatchReason.AMOUNT);
		assertThat(invalidTransitionException.orderId()).isEqualTo(ORDER_ID);
		assertThat(invalidTransitionException.currentStatus()).isEqualTo(OrderStatus.CREATED);
		assertThat(invalidTransitionException.outcome()).isEqualTo(OUTCOME);
	}

	private static PaymentOutcomeCommand command(
			UUID eventId,
			UUID orderId,
			UUID paymentId,
			PaymentOutcome outcome,
			BigDecimal amount,
			String currency,
			Instant occurredAt
	) {
		return new PaymentOutcomeCommand(eventId, orderId, paymentId, outcome, amount, currency, occurredAt);
	}

}