package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.application.port.out.PaymentOutcomeSession;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentOutcomeServiceTest {

	private static final UUID EVENT_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PAYMENT_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00Z");
	private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

	@Test
	void appliesSameOutcomeAndRejectsConflictingTerminalOutcomesAcrossStateMatrix() {
		assertApplied(OrderStatus.CREATED, PaymentOutcome.SUCCEEDED, OrderStatus.PAID);
		assertApplied(OrderStatus.CREATED, PaymentOutcome.FAILED, OrderStatus.PAYMENT_FAILED);
		assertApplied(OrderStatus.EXPIRED, PaymentOutcome.SUCCEEDED, OrderStatus.PAID);
		assertSameOutcome(OrderStatus.PAID, PaymentOutcome.SUCCEEDED);
		assertSameOutcome(OrderStatus.PAYMENT_FAILED, PaymentOutcome.FAILED);
		assertLateFailure(OrderStatus.EXPIRED, PaymentOutcome.FAILED);
		assertInvalidTransition(OrderStatus.PAID, PaymentOutcome.FAILED);
		assertInvalidTransition(OrderStatus.PAYMENT_FAILED, PaymentOutcome.SUCCEEDED);
	}

	@Test
	void duplicateEventWinsAndDoesNotLookUpOrder() {
		RecordingSession session = new RecordingSession(false, Optional.empty());

		PaymentOutcomeResult result = service(session).handle(command(PaymentOutcome.SUCCEEDED, "999.9999", "GBP"));

		assertThat(result).isEqualTo(new PaymentOutcomeResult.SkippedDuplicateEvent(EVENT_ID, ORDER_ID));
		assertThat(session.findOrderCalls).isZero();
		assertThat(session.updateCalls).isZero();
		assertThat(session.eventType).isEqualTo("payment.succeeded");
	}

	@Test
	void missingOrderPrecedesCurrencyAndAmountValidation() {
		RecordingSession session = new RecordingSession(true, Optional.empty());

		assertThatThrownBy(() -> service(session).handle(command(PaymentOutcome.FAILED, "999.9999", "GBP")))
				.isInstanceOf(OrderNotFoundForPaymentEventException.class)
				.satisfies(exception -> {
					OrderNotFoundForPaymentEventException missing = (OrderNotFoundForPaymentEventException) exception;
					assertThat(missing.orderId()).isEqualTo(ORDER_ID);
					assertSafe(missing, "999.9999", "GBP", PAYMENT_ID.toString());
				});
		assertThat(session.findOrderCalls).isEqualTo(1);
	}

	@Test
	void amountMismatchHasPrecedenceWhenAmountAndCurrencyBothDiffer() {
		RecordingSession session = session(OrderStatus.CREATED, "EUR", "10.00");

		assertThatThrownBy(() -> service(session).handle(command(PaymentOutcome.SUCCEEDED, "10.01", "GBP")))
				.isInstanceOf(OrderPaymentMismatchException.class)
				.satisfies(exception -> {
					OrderPaymentMismatchException mismatch = (OrderPaymentMismatchException) exception;
					assertThat(mismatch.reason()).isEqualTo(PaymentMismatchReason.AMOUNT);
					assertThat(mismatch.orderId()).isEqualTo(ORDER_ID);
					assertSafe(mismatch, "10.01", "GBP", PAYMENT_ID.toString());
				});
		assertThat(session.updateCalls).isZero();
	}

	@Test
	void currencyMismatchIsReportedWhenAmountMatches() {
		RecordingSession session = session(OrderStatus.CREATED, "EUR", "10.00");

		assertThatThrownBy(() -> service(session).handle(command(PaymentOutcome.SUCCEEDED, "10.000", "GBP")))
				.isInstanceOf(OrderPaymentMismatchException.class)
				.extracting(exception -> ((OrderPaymentMismatchException) exception).reason())
				.isEqualTo(PaymentMismatchReason.CURRENCY);
	}

	@Test
	void amountScaleDifferencesMatchAndPersistExactContractEventType() {
		RecordingSession session = session(OrderStatus.CREATED, "EUR", "10.0000");

		PaymentOutcomeResult result = service(session).handle(command(PaymentOutcome.FAILED, "10.0", "EUR"));

		assertThat(result).isEqualTo(new PaymentOutcomeResult.Applied(EVENT_ID, ORDER_ID, PaymentOutcome.FAILED));
		assertThat(session.eventType).isEqualTo("payment.failed");
		assertThat(session.updatedStatus).isEqualTo(OrderStatus.PAYMENT_FAILED);
		assertThat(session.updatedAt).isEqualTo(NOW);
	}

	@Test
	void mismatchPrecedesTerminalTransitionValidation() {
		RecordingSession session = session(OrderStatus.PAID, "EUR", "10.00");

		assertThatThrownBy(() -> service(session).handle(command(PaymentOutcome.FAILED, "10.01", "EUR")))
				.isInstanceOf(OrderPaymentMismatchException.class)
				.extracting(exception -> ((OrderPaymentMismatchException) exception).reason())
				.isEqualTo(PaymentMismatchReason.AMOUNT);
	}

	@Test
	void invalidTransitionMessageContainsOnlySafeIdentifiersAndCodes() {
		RecordingSession session = session(OrderStatus.PAID, "EUR", "10.00");

		assertThatThrownBy(() -> service(session).handle(command(PaymentOutcome.FAILED, "10.00", "EUR")))
				.isInstanceOf(InvalidOrderStateTransitionException.class)
				.satisfies(exception -> {
					InvalidOrderStateTransitionException transition =
							(InvalidOrderStateTransitionException) exception;
					assertThat(transition.currentStatus()).isEqualTo(OrderStatus.PAID);
					assertThat(transition.outcome()).isEqualTo(PaymentOutcome.FAILED);
					assertSafe(transition, "10.00", "EUR", PAYMENT_ID.toString());
				});
	}

	private static void assertApplied(OrderStatus current, PaymentOutcome outcome, OrderStatus target) {
		RecordingSession session = session(current, "EUR", "10.00");
		PaymentOutcomeResult result = service(session).handle(command(outcome, "10.000", "EUR"));

		assertThat(result).isEqualTo(new PaymentOutcomeResult.Applied(EVENT_ID, ORDER_ID, outcome));
		assertThat(session.expectedStatus).isEqualTo(current);
		assertThat(session.updatedStatus).isEqualTo(target);
		assertThat(session.updateCalls).isEqualTo(1);
	}

	private static void assertSameOutcome(OrderStatus current, PaymentOutcome outcome) {
		RecordingSession session = session(current, "EUR", "10.00");

		assertThat(service(session).handle(command(outcome, "10.00", "EUR")))
				.isEqualTo(new PaymentOutcomeResult.SkippedSameOutcome(EVENT_ID, ORDER_ID, outcome));
		assertThat(session.updateCalls).isZero();
	}

	private static void assertLateFailure(OrderStatus current, PaymentOutcome outcome) {
		RecordingSession session = session(current, "EUR", "10.00");

		assertThat(service(session).handle(command(outcome, "10.00", "EUR")))
				.isEqualTo(new PaymentOutcomeResult.SkippedLateFailure(EVENT_ID, ORDER_ID));
		assertThat(session.eventType).isEqualTo("payment.failed");
		assertThat(session.updateCalls).isZero();
	}

	private static void assertInvalidTransition(OrderStatus current, PaymentOutcome outcome) {
		RecordingSession session = session(current, "EUR", "10.00");

		assertThatThrownBy(() -> service(session).handle(command(outcome, "10.00", "EUR")))
				.isInstanceOf(InvalidOrderStateTransitionException.class);
		assertThat(session.updateCalls).isZero();
	}

	private static void assertSafe(Throwable exception, String amount, String currency, String paymentId) {
		assertThat(exception.getMessage())
				.contains(ORDER_ID.toString())
				.doesNotContain(amount, currency, paymentId);
		assertThat(exception.getCause()).isNull();
	}

	private static PaymentOutcomeService service(RecordingSession session) {
		PaymentOutcomeTransaction transaction = operation -> operation.apply(session);
		return new PaymentOutcomeService(transaction, FIXED_CLOCK);
	}

	private static RecordingSession session(OrderStatus status, String currency, String amount) {
		return new RecordingSession(
				true,
				Optional.of(new PaymentOutcomeSession.OrderSnapshot(currency, new BigDecimal(amount), status))
		);
	}

	private static PaymentOutcomeCommand command(PaymentOutcome outcome, String amount, String currency) {
		return new PaymentOutcomeCommand(
				EVENT_ID,
				ORDER_ID,
				PAYMENT_ID,
				outcome,
				new BigDecimal(amount),
				currency,
				NOW
		);
	}

	private static final class RecordingSession implements PaymentOutcomeSession {

		private final boolean insertResult;
		private final Optional<OrderSnapshot> order;
		private int findOrderCalls;
		private int updateCalls;
		private String eventType;
		private OrderStatus expectedStatus;
		private OrderStatus updatedStatus;
		private Instant updatedAt;

		private RecordingSession(boolean insertResult, Optional<OrderSnapshot> order) {
			this.insertResult = insertResult;
			this.order = order;
		}

		@Override
		public boolean recordProcessedEvent(UUID eventId, UUID orderId, String eventType, Instant processedAt) {
			this.eventType = eventType;
			return insertResult;
		}

		@Override
		public Optional<OrderSnapshot> findOrderForUpdate(UUID orderId) {
			findOrderCalls++;
			return order;
		}

		@Override
		public void updateOrderStatus(UUID orderId, OrderStatus expectedStatus, OrderStatus status, Instant updatedAt) {
			updateCalls++;
			this.expectedStatus = expectedStatus;
			this.updatedStatus = status;
			this.updatedAt = updatedAt;
		}
	}

}