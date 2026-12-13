package com.orderplatform.payment_service.infrastructure.config;

import java.time.Clock;
import java.util.List;

import com.orderplatform.payment_service.application.port.in.GetPaymentByOrderIdUseCase;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentUseCase;
import com.orderplatform.payment_service.application.port.out.PaymentGateway;
import com.orderplatform.payment_service.application.port.out.PaymentProviderStrategy;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEventRepository;
import com.orderplatform.payment_service.application.service.CurrencyRoutingPaymentGateway;
import com.orderplatform.payment_service.application.service.GetPaymentByOrderIdService;
import com.orderplatform.payment_service.application.service.ProcessOrderCreatedPaymentService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires pure-Java application services and gateways without introducing Spring dependencies into {@code application}.
 */
@Configuration(proxyBeanMethods = false)
public class PaymentApplicationConfiguration {

	@Bean
	@ConditionalOnMissingBean(Clock.class)
	Clock clock() {
		return Clock.systemUTC();
	}

	@Bean
	@ConditionalOnMissingBean(PaymentGateway.class)
	PaymentGateway paymentGateway(List<PaymentProviderStrategy> strategies) {
		return new CurrencyRoutingPaymentGateway(strategies);
	}

	@Bean
	@ConditionalOnMissingBean(ProcessOrderCreatedPaymentUseCase.class)
	ProcessOrderCreatedPaymentUseCase processOrderCreatedPaymentUseCase(
			PaymentRepository paymentRepository,
			ProcessedEventRepository processedEventRepository,
			PaymentGateway paymentGateway,
			Clock clock
	) {
		return new ProcessOrderCreatedPaymentService(
				paymentRepository,
				processedEventRepository,
				paymentGateway,
				clock
		);
	}

	@Bean
	@ConditionalOnMissingBean(GetPaymentByOrderIdUseCase.class)
	GetPaymentByOrderIdUseCase getPaymentByOrderIdUseCase(PaymentRepository paymentRepository) {
		return new GetPaymentByOrderIdService(paymentRepository);
	}

}
