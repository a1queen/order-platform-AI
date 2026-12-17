package com.orderplatform.order_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.order_service.application.OrderRetentionWorker;
import com.orderplatform.order_service.application.port.out.OrderRetentionPort;
import com.orderplatform.order_service.infrastructure.retention.OrderRetentionProperties;
import com.orderplatform.order_service.infrastructure.retention.OrderRetentionScheduler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OrderRetentionProperties.class)
class OrderRetentionConfiguration {

	@Bean
	OrderRetentionWorker orderRetentionWorker(
			OrderRetentionPort orderRetentionPort,
			Clock clock,
			OrderRetentionProperties properties
	) {
		return new OrderRetentionWorker(
				orderRetentionPort,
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
			name = "order.retention.scheduling-enabled",
			havingValue = "true",
			matchIfMissing = true
	)
	static class OrderRetentionSchedulingConfiguration {

		@Bean
		OrderRetentionScheduler orderRetentionScheduler(OrderRetentionWorker orderRetentionWorker) {
			return new OrderRetentionScheduler(orderRetentionWorker);
		}

	}

}