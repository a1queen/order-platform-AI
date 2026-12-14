package com.orderplatform.order_service.application.port.in;

import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import com.orderplatform.order_service.application.PaymentOutcomeResult;

public interface PaymentOutcomeHandler {

	PaymentOutcomeResult handle(PaymentOutcomeCommand command);

}