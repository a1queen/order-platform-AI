package com.orderplatform.payment_service.infrastructure.payment;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;

/**
 * Policy hook evaluated by simulated payment provider adapters before issuing a deterministic charge reference.
 * <p>
 * Production simulations use {@link StatelessSubCentPaymentFaultPolicy}; integration tests in {@code src/test}
 * may supply a programmatic {@code PaymentFaultPolicy} bean without introducing mutable test state into {@code src/main}.
 */
@FunctionalInterface
public interface PaymentFaultPolicy {

	/**
	 * Evaluates whether the simulated provider call should fail transiently or permanently.
	 *
	 * @throws TransientPaymentProviderException if a retryable transient provider fault applies
	 * @throws PermanentPaymentProviderException if a non-retryable permanent provider decline applies
	 */
	void evaluate(PaymentProvider provider, PaymentChargeCommand command);

}
