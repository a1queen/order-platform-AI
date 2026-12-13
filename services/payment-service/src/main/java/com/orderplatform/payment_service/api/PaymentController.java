package com.orderplatform.payment_service.api;

import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.api.dto.PaymentResponse;
import com.orderplatform.payment_service.application.port.in.GetPaymentByOrderIdUseCase;
import com.orderplatform.payment_service.domain.Payment;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

	private final GetPaymentByOrderIdUseCase getPaymentByOrderIdUseCase;

	public PaymentController(GetPaymentByOrderIdUseCase getPaymentByOrderIdUseCase) {
		this.getPaymentByOrderIdUseCase = Objects.requireNonNull(
				getPaymentByOrderIdUseCase,
				"getPaymentByOrderIdUseCase must not be null"
		);
	}

	@GetMapping("/{orderId}")
	public ResponseEntity<PaymentResponse> getPaymentByOrderId(@PathVariable("orderId") UUID orderId) {
		Payment payment = getPaymentByOrderIdUseCase.getByOrderId(orderId);
		return ResponseEntity.ok(PaymentResponseMapper.toResponse(payment));
	}

}
