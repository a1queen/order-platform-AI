package com.orderplatform.order_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.order_service.application.PaymentOutcomeService;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import com.orderplatform.order_service.application.port.out.PaymentOutcomeTransaction;
import com.orderplatform.order_service.infrastructure.persistence.JdbcPaymentOutcomeTransaction;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

@Configuration(proxyBeanMethods = false)
public class PaymentOutcomeHandlerConfiguration {

	@Bean
	PaymentOutcomeTransaction paymentOutcomeTransaction(JdbcClient jdbcClient) {
		return new JdbcPaymentOutcomeTransaction(jdbcClient);
	}

	@Bean
	PaymentOutcomeHandler paymentOutcomeHandler(PaymentOutcomeTransaction transaction, Clock clock) {
		return new PaymentOutcomeService(transaction, clock);
	}

}