package com.orderplatform.payment_service.application.service;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.PaymentProviderStrategy;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CurrencyRoutingPaymentGatewayTest {

	private static final UUID ORDER_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final PaymentProvider BLIK = PaymentProvider.of("BLIK");
	private static final PaymentProvider STRIPE_CARD = PaymentProvider.of("STRIPE_CARD");

	@Test
	void routesCommandsToMatchingStrategyByCurrency() {
		PaymentProviderStrategy blikStrategy = stubStrategy(BLIK, Set.of("PLN"), "blik-ref-1");
		PaymentProviderStrategy stripeStrategy = stubStrategy(STRIPE_CARD, Set.of("EUR", "USD"), "stripe-ref-1");
		CurrencyRoutingPaymentGateway gateway = new CurrencyRoutingPaymentGateway(List.of(blikStrategy, stripeStrategy));

		assertThat(gateway.registeredCurrencies()).containsExactlyInAnyOrder("PLN", "EUR", "USD");

		PaymentChargeResult plnResult = gateway.charge(
				PaymentChargeCommand.forOrder(ORDER_ID, Money.of(new BigDecimal("100.0000"), "PLN"))
		);
		assertThat(plnResult.provider()).isEqualTo(BLIK);
		assertThat(plnResult.providerReference()).isEqualTo("blik-ref-1");

		PaymentChargeResult eurResult = gateway.charge(
				PaymentChargeCommand.forOrder(ORDER_ID, Money.of(new BigDecimal("50.0000"), "EUR"))
		);
		assertThat(eurResult.provider()).isEqualTo(STRIPE_CARD);

		PaymentChargeResult usdResult = gateway.charge(
				PaymentChargeCommand.forOrder(ORDER_ID, Money.of(new BigDecimal("75.0000"), "USD"))
		);
		assertThat(usdResult.provider()).isEqualTo(STRIPE_CARD);
	}

	@Test
	void throwsUnsupportedCurrencyExceptionForUnmappedValidCurrency() {
		CurrencyRoutingPaymentGateway gateway = new CurrencyRoutingPaymentGateway(
				List.of(stubStrategy(BLIK, Set.of("PLN"), "blik-ref"))
		);
		PaymentChargeCommand gbpCommand = PaymentChargeCommand.forOrder(
				ORDER_ID,
				Money.of(new BigDecimal("40.0000"), "GBP")
		);

		assertThatThrownBy(() -> gateway.charge(gbpCommand))
				.isInstanceOf(UnsupportedCurrencyException.class)
				.satisfies(ex -> {
					UnsupportedCurrencyException uce = (UnsupportedCurrencyException) ex;
					assertThat(uce.currency()).isEqualTo("GBP");
					assertThat(uce.isRetryable()).isFalse();
				});
	}

	@Test
	void emptyStrategiesListAllowsConstructionAndRejectsChargesAsUnsupportedCurrency() {
		CurrencyRoutingPaymentGateway gateway = new CurrencyRoutingPaymentGateway(List.of());
		PaymentChargeCommand plnCommand = PaymentChargeCommand.forOrder(
				ORDER_ID,
				Money.of(new BigDecimal("10.0000"), "PLN")
		);

		assertThat(gateway.registeredCurrencies()).isEmpty();
		assertThatThrownBy(() -> gateway.charge(plnCommand))
				.isInstanceOf(UnsupportedCurrencyException.class);
	}

	@Test
	void failsFastOnNullInvalidOrDuplicateStrategyRegistrations() {
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("strategies must not be null");

		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(Arrays.asList((PaymentProviderStrategy) null)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("null elements");

		PaymentProviderStrategy nullProviderStrategy = stubStrategy(null, Set.of("PLN"), "ref");
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(nullProviderStrategy)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("null provider");

		PaymentProviderStrategy emptyCurrenciesStrategy = stubStrategy(BLIK, Set.of(), "ref");
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(emptyCurrenciesStrategy)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("at least one currency");

		PaymentProviderStrategy invalidIsoCurrencyStrategy = stubStrategy(BLIK, Set.of("ZZZ"), "ref");
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(invalidIsoCurrencyStrategy)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("invalid ISO-4217 currency: ZZZ");

		PaymentProviderStrategy lowercaseCurrencyStrategy = stubStrategy(BLIK, Set.of("pln"), "ref");
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(lowercaseCurrencyStrategy)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("invalid ISO-4217 currency: pln");

		PaymentProviderStrategy nullCurrencyElementStrategy = stubStrategy(
				BLIK,
				Collections.singleton(null),
				"ref"
		);
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(nullCurrencyElementStrategy)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("invalid ISO-4217 currency");

		PaymentProviderStrategy firstEur = stubStrategy(STRIPE_CARD, Set.of("EUR", "USD"), "ref-1");
		PaymentProviderStrategy duplicateEur = stubStrategy(PaymentProvider.of("ADYEN"), Set.of("EUR"), "ref-2");
		assertThatThrownBy(() -> new CurrencyRoutingPaymentGateway(List.of(firstEur, duplicateEur)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("Duplicate PaymentProviderStrategy registration for currency EUR")
				.hasMessageContaining("STRIPE_CARD")
				.hasMessageContaining("ADYEN");
	}

	@Test
	void rejectsNullCommandAndNullStrategyResult() {
		PaymentProviderStrategy nullResultStrategy = new PaymentProviderStrategy() {
			@Override
			public PaymentProvider provider() {
				return BLIK;
			}

			@Override
			public Set<String> supportedCurrencies() {
				return Set.of("PLN");
			}

			@Override
			public PaymentChargeResult charge(PaymentChargeCommand command) {
				return null;
			}
		};
		CurrencyRoutingPaymentGateway gateway = new CurrencyRoutingPaymentGateway(List.of(nullResultStrategy));

		assertThatThrownBy(() -> gateway.charge(null))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("command must not be null");

		PaymentChargeCommand plnCommand = PaymentChargeCommand.forOrder(
				ORDER_ID,
				Money.of(new BigDecimal("10.0000"), "PLN")
		);
		assertThatThrownBy(() -> gateway.charge(plnCommand))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("returned null result");
	}

	private static PaymentProviderStrategy stubStrategy(
			PaymentProvider provider,
			Set<String> currencies,
			String reference
	) {
		return new PaymentProviderStrategy() {
			@Override
			public PaymentProvider provider() {
				return provider;
			}

			@Override
			public Set<String> supportedCurrencies() {
				return currencies;
			}

			@Override
			public PaymentChargeResult charge(PaymentChargeCommand command) {
				return new PaymentChargeResult(provider, reference);
			}
		};
	}

}
