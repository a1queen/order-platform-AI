package com.orderplatform.payment_service.application.port.out;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;

/**
 * Outbound gateway port that selects the matching {@link PaymentProviderStrategy} for an order's ISO-4217 currency
 * and executes the charge.
 * <p>
 * Must <strong>NOT</strong> be invoked inside an active database transaction so JDBC connections are never held
 * across external provider I/O.
 */
public interface PaymentGateway {

	/**
	 * Routes {@code command} by {@code command.money().currency()} and charges the order idempotently.
	 *
	 * @throws UnsupportedCurrencyException      if no strategy is registered for {@code command.money().currency()}
	 * @throws TransientPaymentProviderException if the selected provider encounters a retryable transient fault
	 * @throws PermanentPaymentProviderException if the selected provider permanently declines the payment
	 */
	PaymentChargeResult charge(PaymentChargeCommand command);

}
