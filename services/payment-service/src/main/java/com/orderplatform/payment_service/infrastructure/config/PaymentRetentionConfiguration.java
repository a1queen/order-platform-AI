package com.orderplatform.payment_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.payment_service.application.PaymentRetentionWorker;
import com.orderplatform.payment_service.application.port.out.PaymentRetentionPort;
import com.orderplatform.payment_service.infrastructure.retention.PaymentRetentionProperties;
import com.orderplatform.payment_service.infrastructure.retention.PaymentRetentionScheduler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(PaymentRetentionProperties.class)
class PaymentRetentionConfiguration {

	@Bean
	PaymentRetentionWorker paymentRetentionWorker(
			PaymentRetentionPort paymentRetentionPort,
			Clock clock,
			PaymentRetentionProperties properties
	) {
		return new PaymentRetentionWorker(
				paymentRetentionPort,
				clock,
				properties.outboxTtl(),
				properties.processedEventsTtl(),
				properties.batchSize(),
				properties.enabled()
		);
	}

	@Configuration(proxyBeanMethods = false)
	@EnableScheduling
	@ConditionalOnProperty(
			name = "payment.retention.scheduling-enabled",
			havingValue = "true",
			matchIfMissing = true
	)
	static class PaymentRetentionSchedulingConfiguration {

		@Bean
		PaymentRetentionScheduler paymentRetentionScheduler(PaymentRetentionWorker paymentRetentionWorker) {
			return new PaymentRetentionScheduler(paymentRetentionWorker);
		}

	}

}