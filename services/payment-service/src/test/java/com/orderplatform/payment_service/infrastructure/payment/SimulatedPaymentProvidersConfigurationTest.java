package com.orderplatform.payment_service.infrastructure.payment;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class SimulatedPaymentProvidersConfigurationTest {

	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
			.withUserConfiguration(SimulatedPaymentProvidersConfiguration.class);

	@Test
	void doesNotRegisterSimulatedProvidersWhenPropertyIsUnset() {
		contextRunner.run(context -> {
			assertThat(context).doesNotHaveBean(PaymentFaultPolicy.class);
			assertThat(context).doesNotHaveBean(SimulatedBlikGatewayAdapter.class);
			assertThat(context).doesNotHaveBean(SimulatedStripeCardGatewayAdapter.class);
		});
	}

	@Test
	void doesNotRegisterSimulatedProvidersWhenPropertyIsFalse() {
		contextRunner
				.withPropertyValues("payment.providers.simulated.enabled=false")
				.run(context -> {
					assertThat(context).doesNotHaveBean(PaymentFaultPolicy.class);
					assertThat(context).doesNotHaveBean(SimulatedBlikGatewayAdapter.class);
					assertThat(context).doesNotHaveBean(SimulatedStripeCardGatewayAdapter.class);
				});
	}

	@Test
	void registersSimulatedProvidersOnlyWhenPropertyIsExplicitlyTrue() {
		contextRunner
				.withPropertyValues("payment.providers.simulated.enabled=true")
				.run(context -> {
					assertThat(context).hasSingleBean(PaymentFaultPolicy.class);
					assertThat(context).hasSingleBean(SimulatedBlikGatewayAdapter.class);
					assertThat(context).hasSingleBean(SimulatedStripeCardGatewayAdapter.class);
				});
	}

}
