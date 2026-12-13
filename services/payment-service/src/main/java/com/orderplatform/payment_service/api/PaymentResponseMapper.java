package com.orderplatform.payment_service.api;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

import com.orderplatform.payment_service.api.dto.PaymentResponse;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;

public final class PaymentResponseMapper {

	private PaymentResponseMapper() {
	}

	public static PaymentResponse toResponse(Payment payment) {
		Objects.requireNonNull(payment, "payment must not be null");
		return new PaymentResponse(
				payment.id(),
				payment.orderId(),
				formatMoney(payment.amount()),
				payment.currency(),
				payment.status().name(),
				payment.provider().code(),
				payment.providerReference(),
				payment.failureReason(),
				payment.createdAt(),
				payment.updatedAt()
		);
	}

	private static String formatMoney(BigDecimal amount) {
		return amount.setScale(Money.MAX_SCALE, RoundingMode.UNNECESSARY).toPlainString();
	}

}
