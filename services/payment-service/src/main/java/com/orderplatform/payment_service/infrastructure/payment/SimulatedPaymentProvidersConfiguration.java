package com.orderplatform.payment_service.infrastructure.payment;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Registers deterministic simulated payment provider adapters ({@code BLIK} for {@code PLN},
 * {@code STRIPE_CARD} for {@code EUR}/{@code USD}) only when {@code payment.providers.simulated.enabled}
 * is explicitly set to {@code true} (fail-closed by default).
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
		name = "payment.providers.simulated.enabled",
		havingValue = "true",
		matchIfMissing = false
)
public class SimulatedPaymentProvidersConfiguration {

	@Bean
	@ConditionalOnMissingBean(PaymentFaultPolicy.class)
	PaymentFaultPolicy statelessSubCentPaymentFaultPolicy() {
		return new StatelessSubCentPaymentFaultPolicy();
	}

	@Bean
	SimulatedBlikGatewayAdapter simulatedBlikGatewayAdapter(PaymentFaultPolicy paymentFaultPolicy) {
		return new SimulatedBlikGatewayAdapter(paymentFaultPolicy);
	}

	@Bean
	SimulatedStripeCardGatewayAdapter simulatedStripeCardGatewayAdapter(PaymentFaultPolicy paymentFaultPolicy) {
		return new SimulatedStripeCardGatewayAdapter(paymentFaultPolicy);
	}

}
