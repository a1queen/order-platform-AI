package com.orderplatform.order_service.application;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;

import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeSession;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.domain.OrderStatus;

public class PaymentOutcomeService implements PaymentOutcomeHandler {

	private final PaymentOutcomeTransaction transaction;
	private final Clock clock;

	public PaymentOutcomeService(PaymentOutcomeTransaction transaction, Clock clock) {
		this.transaction = Objects.requireNonNull(transaction, "transaction must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	@Override
	public PaymentOutcomeResult handle(PaymentOutcomeCommand command) {
		Objects.requireNonNull(command, "command must not be null");

		return transaction.execute(session -> handle(command, session));
	}

	private PaymentOutcomeResult handle(PaymentOutcomeCommand command, PaymentOutcomeSession session) {
		Instant now = clock.instant();
		String eventType = eventType(command.outcome());
		if (!session.recordProcessedEvent(command.eventId(), command.orderId(), eventType, now)) {
			return new PaymentOutcomeResult.SkippedDuplicateEvent(command.eventId(), command.orderId());
		}

		PaymentOutcomeSession.OrderSnapshot order = session.findOrderForUpdate(command.orderId())
				.orElseThrow(() -> new OrderNotFoundForPaymentEventException(command.orderId()));

		PaymentMismatchReason mismatchReason = mismatchReason(command, order);
		if (mismatchReason != null) {
			throw new OrderPaymentMismatchException(command.orderId(), mismatchReason);
		}

		OrderStatus targetStatus = targetStatus(command.outcome());
		if (order.status() == OrderStatus.CREATED
				|| (order.status() == OrderStatus.EXPIRED && command.outcome() == PaymentOutcome.SUCCEEDED)) {
			session.updateOrderStatus(command.orderId(), order.status(), targetStatus, now);
			return new PaymentOutcomeResult.Applied(command.eventId(), command.orderId(), command.outcome());
		}
		if (order.status() == OrderStatus.EXPIRED && command.outcome() == PaymentOutcome.FAILED) {
			return new PaymentOutcomeResult.SkippedLateFailure(command.eventId(), command.orderId());
		}
		if (order.status() == targetStatus) {
			return new PaymentOutcomeResult.SkippedSameOutcome(command.eventId(), command.orderId(), command.outcome());
		}
		throw new InvalidOrderStateTransitionException(command.orderId(), order.status(), command.outcome());
	}

	private static PaymentMismatchReason mismatchReason(
			PaymentOutcomeCommand command,
			PaymentOutcomeSession.OrderSnapshot order
	) {
		if (command.amount().compareTo(order.totalAmount()) != 0) {
			return PaymentMismatchReason.AMOUNT;
		}
		if (!command.currency().equals(order.currency())) {
			return PaymentMismatchReason.CURRENCY;
		}
		return null;
	}

	private static OrderStatus targetStatus(PaymentOutcome outcome) {
		return switch (outcome) {
			case SUCCEEDED -> OrderStatus.PAID;
			case FAILED -> OrderStatus.PAYMENT_FAILED;
		};
	}

	private static String eventType(PaymentOutcome outcome) {
		return switch (outcome) {
			case SUCCEEDED -> "payment.succeeded";
			case FAILED -> "payment.failed";
		};
	}

}