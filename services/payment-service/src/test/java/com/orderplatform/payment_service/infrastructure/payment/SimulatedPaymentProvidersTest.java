package com.orderplatform.payment_service.infrastructure.payment;

import java.math.BigDecimal;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentProviderStrategy;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import com.orderplatform.payment_service.infrastructure.config.PaymentApplicationConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class SimulatedPaymentProvidersTest {

	private static final UUID ORDER_ID_1 = UUID.fromString("44444444-4444-4444-4444-444444444444");
	private static final UUID ORDER_ID_2 = UUID.fromString("55555555-5555-5555-5555-555555555555");

	private final StatelessSubCentPaymentFaultPolicy statelessPolicy = new StatelessSubCentPaymentFaultPolicy();
	private final SimulatedBlikGatewayAdapter blikAdapter = new SimulatedBlikGatewayAdapter(statelessPolicy);
	private final SimulatedStripeCardGatewayAdapter stripeAdapter =
			new SimulatedStripeCardGatewayAdapter(statelessPolicy);

	@ParameterizedTest
	@ValueSource(strings = {"10.0000", "10.0001", "10.0041", "10.0043", "10.0052", "10.0054", "10.0099", "999.9900"})
	void succeedsDeterministicallyWithSha256ReferenceForAllNonFaultSubCentRemainders(String rawAmount) {
		PaymentChargeCommand plnCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal(rawAmount), "PLN")
		);
		PaymentChargeResult firstBlik = blikAdapter.charge(plnCommand);
		PaymentChargeResult retriedBlik = blikAdapter.charge(plnCommand);

		assertThat(firstBlik.provider()).isEqualTo(SimulatedBlikGatewayAdapter.PROVIDER);
		assertThat(firstBlik.providerReference())
				.startsWith("sim-blik-")
				.hasSize("sim-blik-".length() + 64)
				.matches("^sim-blik-[0-9a-f]{64}$")
				.isEqualTo(retriedBlik.providerReference());

		PaymentChargeCommand differentOrderPlnCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_2,
				Money.of(new BigDecimal(rawAmount), "PLN")
		);
		assertThat(blikAdapter.charge(differentOrderPlnCommand).providerReference())
				.isNotEqualTo(firstBlik.providerReference());

		PaymentChargeCommand eurCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal(rawAmount), "EUR")
		);
		PaymentChargeCommand usdCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal(rawAmount), "USD")
		);
		PaymentChargeResult eurResult = stripeAdapter.charge(eurCommand);
		PaymentChargeResult usdResult = stripeAdapter.charge(usdCommand);

		assertThat(eurResult.provider()).isEqualTo(SimulatedStripeCardGatewayAdapter.PROVIDER);
		assertThat(eurResult.providerReference())
				.matches("^sim-stripe_card-[0-9a-f]{64}$")
				.isNotEqualTo(usdResult.providerReference());
	}

	@Test
	void triggersTransientFailureWhenSubCentRemainderIs0053() {
		PaymentChargeCommand blikTransient = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("49.0053"), "PLN")
		);
		assertThatThrownBy(() -> blikAdapter.charge(blikTransient))
				.isInstanceOf(TransientPaymentProviderException.class)
				.satisfies(ex -> {
					TransientPaymentProviderException tpe = (TransientPaymentProviderException) ex;
					assertThat(tpe.provider()).isEqualTo(SimulatedBlikGatewayAdapter.PROVIDER);
					assertThat(tpe.isRetryable()).isTrue();
				});

		PaymentChargeCommand stripeTransient = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("0.9953"), "EUR")
		);
		assertThatThrownBy(() -> stripeAdapter.charge(stripeTransient))
				.isInstanceOf(TransientPaymentProviderException.class)
				.satisfies(ex -> {
					TransientPaymentProviderException tpe = (TransientPaymentProviderException) ex;
					assertThat(tpe.provider()).isEqualTo(SimulatedStripeCardGatewayAdapter.PROVIDER);
					assertThat(tpe.isRetryable()).isTrue();
				});
	}

	@Test
	void triggersPermanentDeclineWhenSubCentRemainderIs0042() {
		PaymentChargeCommand blikPermanent = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("49.0042"), "PLN")
		);
		assertThatThrownBy(() -> blikAdapter.charge(blikPermanent))
				.isInstanceOf(PermanentPaymentProviderException.class)
				.satisfies(ex -> {
					PermanentPaymentProviderException ppe = (PermanentPaymentProviderException) ex;
					assertThat(ppe.provider()).isEqualTo(SimulatedBlikGatewayAdapter.PROVIDER);
					assertThat(ppe.failureReason()).isNotBlank();
					assertThat(ppe.isRetryable()).isFalse();
				});

		PaymentChargeCommand stripePermanent = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("120.5542"), "USD")
		);
		assertThatThrownBy(() -> stripeAdapter.charge(stripePermanent))
				.isInstanceOf(PermanentPaymentProviderException.class)
				.satisfies(ex -> {
					PermanentPaymentProviderException ppe = (PermanentPaymentProviderException) ex;
					assertThat(ppe.provider()).isEqualTo(SimulatedStripeCardGatewayAdapter.PROVIDER);
					assertThat(ppe.failureReason()).isNotBlank();
					assertThat(ppe.isRetryable()).isFalse();
				});
	}

	@Test
	void adaptersDefensivelyRejectUnsupportedCurrenciesWhenInvokedDirectly() {
		PaymentChargeCommand eurCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("15.0000"), "EUR")
		);
		assertThatThrownBy(() -> blikAdapter.charge(eurCommand))
				.isInstanceOf(UnsupportedCurrencyException.class);

		PaymentChargeCommand plnCommand = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("15.0000"), "PLN")
		);
		assertThatThrownBy(() -> stripeAdapter.charge(plnCommand))
				.isInstanceOf(UnsupportedCurrencyException.class);
	}

	@Test
	void programmableTestFaultPolicySupportsScriptedTransientRetriesBeforeSuccess() {
		ProgrammablePaymentFaultPolicy programmablePolicy = new ProgrammablePaymentFaultPolicy()
				.enqueueTransientFailures(ORDER_ID_1, 2, "Scripted timeout");
		SimulatedBlikGatewayAdapter scriptedBlik = new SimulatedBlikGatewayAdapter(programmablePolicy);
		PaymentChargeCommand command = PaymentChargeCommand.forOrder(
				ORDER_ID_1,
				Money.of(new BigDecimal("25.0000"), "PLN")
		);

		assertThatThrownBy(() -> scriptedBlik.charge(command))
				.isInstanceOf(TransientPaymentProviderException.class);
		assertThatThrownBy(() -> scriptedBlik.charge(command))
				.isInstanceOf(TransientPaymentProviderException.class);

		PaymentChargeResult thirdAttempt = scriptedBlik.charge(command);
		assertThat(thirdAttempt.provider()).isEqualTo(SimulatedBlikGatewayAdapter.PROVIDER);
		assertThat(thirdAttempt.providerReference()).startsWith("sim-blik-");
	}

	@Test
	void springConfigurationGatesSimulatedProvidersBehindPropertyAndAllowsTestFaultPolicyOverride() {
		ApplicationContextRunner contextRunner = new ApplicationContextRunner()
				.withUserConfiguration(
						SimulatedPaymentProvidersConfiguration.class,
						PaymentApplicationConfiguration.class
				)
				.withBean(PaymentRepository.class, () -> mock(PaymentRepository.class))
				.withBean(ProcessedEventRepository.class, () -> mock(ProcessedEventRepository.class));

		// Fail-closed when property is unset
		contextRunner.run(context -> {
			assertThat(context).doesNotHaveBean(PaymentFaultPolicy.class);
			assertThat(context).doesNotHaveBean(SimulatedBlikGatewayAdapter.class);
			assertThat(context).doesNotHaveBean(SimulatedStripeCardGatewayAdapter.class);

			PaymentGateway gateway = context.getBean(PaymentGateway.class);
			assertThatThrownBy(() -> gateway.charge(PaymentChargeCommand.forOrder(
					ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "PLN")
			))).isInstanceOf(UnsupportedCurrencyException.class);
		});

		contextRunner
				.withPropertyValues("payment.providers.simulated.enabled=true")
				.run(context -> {
					assertThat(context).hasSingleBean(PaymentFaultPolicy.class);
					assertThat(context.getBean(PaymentFaultPolicy.class))
							.isInstanceOf(StatelessSubCentPaymentFaultPolicy.class);
					assertThat(context.getBeansOfType(PaymentProviderStrategy.class)).hasSize(2);

					PaymentGateway gateway = context.getBean(PaymentGateway.class);
					assertThat(gateway.charge(PaymentChargeCommand.forOrder(
							ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "PLN")
					)).provider()).isEqualTo(SimulatedBlikGatewayAdapter.PROVIDER);
					assertThat(gateway.charge(PaymentChargeCommand.forOrder(
							ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "EUR")
					)).provider()).isEqualTo(SimulatedStripeCardGatewayAdapter.PROVIDER);
					assertThat(gateway.charge(PaymentChargeCommand.forOrder(
							ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "USD")
					)).provider()).isEqualTo(SimulatedStripeCardGatewayAdapter.PROVIDER);
				});

		contextRunner
				.withPropertyValues("payment.providers.simulated.enabled=false")
				.run(context -> {
					assertThat(context).doesNotHaveBean(PaymentFaultPolicy.class);
					assertThat(context).doesNotHaveBean(SimulatedBlikGatewayAdapter.class);
					assertThat(context).doesNotHaveBean(SimulatedStripeCardGatewayAdapter.class);

					PaymentGateway gateway = context.getBean(PaymentGateway.class);
					assertThatThrownBy(() -> gateway.charge(PaymentChargeCommand.forOrder(
							ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "PLN")
					))).isInstanceOf(UnsupportedCurrencyException.class);
				});

		ProgrammablePaymentFaultPolicy customTestPolicy = new ProgrammablePaymentFaultPolicy()
				.enqueuePermanentDecline(ORDER_ID_1, "Scripted test decline");
		contextRunner
				.withPropertyValues("payment.providers.simulated.enabled=true")
				.withBean(PaymentFaultPolicy.class, () -> customTestPolicy)
				.run(context -> {
					assertThat(context.getBean(PaymentFaultPolicy.class)).isSameAs(customTestPolicy);
					PaymentGateway gateway = context.getBean(PaymentGateway.class);
					assertThatThrownBy(() -> gateway.charge(PaymentChargeCommand.forOrder(
							ORDER_ID_1, Money.of(new BigDecimal("10.0000"), "PLN")
					)))
							.isInstanceOf(PermanentPaymentProviderException.class)
							.hasMessageContaining("Scripted test decline");
				});
	}

}
