package com.orderplatform.payment_service.application.service;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentProviderStrategy;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;

/**
 * Pure-Java {@link PaymentGateway} router that maps validated ISO-4217 currency codes to registered
 * {@link PaymentProviderStrategy} instances.
 * <p>
 * Fails fast during construction on null strategies, empty/invalid ISO-4217 currency declarations, or duplicate
 * currency registrations across strategies, and throws {@link UnsupportedCurrencyException} at runtime when
 * a valid currency has no registered strategy.
 */
public final class CurrencyRoutingPaymentGateway implements PaymentGateway {

	private final Map<String, PaymentProviderStrategy> strategiesByCurrency;

	public CurrencyRoutingPaymentGateway(Collection<? extends PaymentProviderStrategy> strategies) {
		if (strategies == null) {
			throw new IllegalArgumentException("strategies must not be null");
		}
		Map<String, PaymentProviderStrategy> routingTable = new LinkedHashMap<>();
		for (PaymentProviderStrategy strategy : strategies) {
			if (strategy == null) {
				throw new IllegalArgumentException("strategies must not contain null elements");
			}
			PaymentProvider provider = strategy.provider();
			if (provider == null) {
				throw new IllegalArgumentException(
						"PaymentProviderStrategy " + strategy.getClass().getName() + " returned null provider"
				);
			}
			Set<String> currencies = strategy.supportedCurrencies();
			if (currencies == null || currencies.isEmpty()) {
				throw new IllegalArgumentException(
						"PaymentProviderStrategy for provider " + provider.code() + " must support at least one currency"
				);
			}
			for (String currency : currencies) {
				if (!Money.isValidCurrency(currency)) {
					throw new IllegalArgumentException(
							"PaymentProviderStrategy for provider " + provider.code()
									+ " declared invalid ISO-4217 currency: " + currency
					);
				}
				PaymentProviderStrategy existing = routingTable.putIfAbsent(currency, strategy);
				if (existing != null) {
					throw new IllegalArgumentException(
							"Duplicate PaymentProviderStrategy registration for currency " + currency
									+ ": " + existing.provider().code() + " and " + provider.code()
					);
				}
			}
		}
		this.strategiesByCurrency = Map.copyOf(routingTable);
	}

	@Override
	public PaymentChargeResult charge(PaymentChargeCommand command) {
		if (command == null) {
			throw new PaymentDomainValidationException("command must not be null");
		}
		String currency = command.money().currency();
		PaymentProviderStrategy strategy = strategiesByCurrency.get(currency);
		if (strategy == null) {
			throw new UnsupportedCurrencyException(currency);
		}
		PaymentChargeResult result = strategy.charge(command);
		if (result == null) {
			throw new IllegalStateException(
					"PaymentProviderStrategy for provider " + strategy.provider().code() + " returned null result"
			);
		}
		return result;
	}

	public Set<String> registeredCurrencies() {
		return strategiesByCurrency.keySet();
	}

}
