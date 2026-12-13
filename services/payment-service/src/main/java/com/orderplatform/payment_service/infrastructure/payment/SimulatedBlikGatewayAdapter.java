package com.orderplatform.payment_service.infrastructure.payment;

import java.util.Objects;
import java.util.Set;

import com.orderplatform.payment_service.application.port.out.PaymentProviderStrategy;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;

/**
 * Deterministic simulated {@code BLIK} payment provider adapter handling {@code PLN} charges.
 * <p>
 * Intended to be disabled via {@code payment.providers.simulated.enabled=false} and replaced when a real
 * BLIK / PSP integration is configured.
 */
public final class SimulatedBlikGatewayAdapter implements PaymentProviderStrategy {

	public static final PaymentProvider PROVIDER = PaymentProvider.of("BLIK");

	private static final Set<String> SUPPORTED_CURRENCIES = Set.of("PLN");

	private final PaymentFaultPolicy faultPolicy;

	public SimulatedBlikGatewayAdapter(PaymentFaultPolicy faultPolicy) {
		this.faultPolicy = Objects.requireNonNull(faultPolicy, "faultPolicy must not be null");
	}

	@Override
	public PaymentProvider provider() {
		return PROVIDER;
	}

	@Override
	public Set<String> supportedCurrencies() {
		return SUPPORTED_CURRENCIES;
	}

	@Override
	public PaymentChargeResult charge(PaymentChargeCommand command) {
		if (command == null) {
			throw new PaymentDomainValidationException("command must not be null");
		}
		String currency = command.money().currency();
		if (!SUPPORTED_CURRENCIES.contains(currency)) {
			throw new UnsupportedCurrencyException(currency);
		}
		faultPolicy.evaluate(PROVIDER, command);
		return new PaymentChargeResult(
				PROVIDER,
				SimulatedProviderReferenceGenerator.generate(PROVIDER, command)
		);
	}

}
