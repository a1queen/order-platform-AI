package com.orderplatform.payment_service.application.port.out;

import java.util.Set;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;

/**
 * Outbound strategy port implemented by each payment service provider adapter (e.g. {@code BLIK}, {@code STRIPE_CARD}).
 * <p>
 * Implementations perform external provider I/O (or deterministic simulation) and <strong>must be invoked strictly
 * outside any open database transaction</strong>.
 */
public interface PaymentProviderStrategy {

	PaymentProvider provider();

	Set<String> supportedCurrencies();

	/**
	 * Executes an idempotent charge attempt against this payment provider.
	 * <p>
	 * Must NOT be called inside an active database transaction.
	 *
	 * @throws TransientPaymentProviderException if the provider fails transiently and the event should be retried
	 * @throws PermanentPaymentProviderException if the provider permanently declines the payment
	 */
	PaymentChargeResult charge(PaymentChargeCommand command);

}
