package com.orderplatform.payment_service.infrastructure.payment;

import java.math.BigDecimal;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;

/**
 * Stateless deterministic sub-cent fault policy for simulated payment providers.
 * <p>
 * Evaluates {@code amount.remainder(0.01)}:
 * <ul>
 *   <li>{@code 0.0053} &rarr; {@link TransientPaymentProviderException} (retryable)</li>
 *   <li>{@code 0.0042} &rarr; {@link PermanentPaymentProviderException} (permanent provider decline)</li>
 *   <li>All other valid {@code NUMERIC(19, 4)} remainders &rarr; succeeds deterministically</li>
 * </ul>
 */
public final class StatelessSubCentPaymentFaultPolicy implements PaymentFaultPolicy {

	public static final BigDecimal ONE_CENT = new BigDecimal("0.01");
	public static final BigDecimal TRANSIENT_FAULT_REMAINDER = new BigDecimal("0.0053");
	public static final BigDecimal PERMANENT_FAULT_REMAINDER = new BigDecimal("0.0042");

	@Override
	public void evaluate(PaymentProvider provider, PaymentChargeCommand command) {
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		if (command == null) {
			throw new PaymentDomainValidationException("command must not be null");
		}
		BigDecimal subCentRemainder = command.money().amount().remainder(ONE_CENT);
		if (subCentRemainder.compareTo(TRANSIENT_FAULT_REMAINDER) == 0) {
			throw new TransientPaymentProviderException(
					provider,
					"Simulated transient provider failure (sub-cent remainder 0.0053) from " + provider.code()
			);
		}
		if (subCentRemainder.compareTo(PERMANENT_FAULT_REMAINDER) == 0) {
			throw new PermanentPaymentProviderException(
					provider,
					"Simulated permanent payment decline (sub-cent remainder 0.0042) by " + provider.code()
			);
		}
	}

}
