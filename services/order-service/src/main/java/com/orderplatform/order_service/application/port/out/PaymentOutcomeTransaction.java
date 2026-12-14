package com.orderplatform.order_service.application.port.out;

import java.util.function.Function;

import com.orderplatform.order_service.application.PaymentOutcomeResult;

public interface PaymentOutcomeTransaction {

	PaymentOutcomeResult execute(Function<PaymentOutcomeSession, PaymentOutcomeResult> operation);

}