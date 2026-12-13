package com.orderplatform.payment_service.application.port.in;

import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;

/**
 * Inbound application query port for retrieving a settled payment by its {@code orderId}.
 */
public interface GetPaymentByOrderIdUseCase {

	Payment getByOrderId(UUID orderId);

}
