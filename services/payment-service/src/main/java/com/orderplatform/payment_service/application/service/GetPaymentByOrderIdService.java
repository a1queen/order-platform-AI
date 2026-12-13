package com.orderplatform.payment_service.application.service;

import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.in.GetPaymentByOrderIdUseCase;
import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;

/**
 * Pure-Java read query service for looking up a settled {@link Payment} by {@code orderId}.
 */
public class GetPaymentByOrderIdService implements GetPaymentByOrderIdUseCase {

	private final PaymentRepository paymentRepository;

	public GetPaymentByOrderIdService(PaymentRepository paymentRepository) {
		this.paymentRepository = Objects.requireNonNull(paymentRepository, "paymentRepository must not be null");
	}

	@Override
	public Payment getByOrderId(UUID orderId) {
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		return paymentRepository.findByOrderId(orderId)
				.orElseThrow(() -> new PaymentNotFoundException(orderId));
	}

}
