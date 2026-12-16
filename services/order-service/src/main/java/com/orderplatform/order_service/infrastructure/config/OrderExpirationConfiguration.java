package com.orderplatform.order_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.order_service.application.OrderExpirationWorker;
import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import com.orderplatform.order_service.infrastructure.expiration.OrderExpirationProperties;
import com.orderplatform.order_service.infrastructure.expiration.OrderExpirationScheduler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OrderExpirationProperties.class)
class OrderExpirationConfiguration {

	@Bean
	OrderExpirationWorker orderExpirationWorker(
			OrderExpirationPort orderExpirationPort,
			Clock clock,
			OrderExpirationProperties properties
	) {
		return new OrderExpirationWorker(
				orderExpirationPort,
				clock,
				properties.ttl(),
				properties.batchSize(),
				properties.enabled()
		);
	}

	@Configuration(proxyBeanMethods = false)
	@EnableScheduling
	@ConditionalOnProperty(
			name = "order.expiration.scheduling-enabled",
			havingValue = "true",
			matchIfMissing = true
	)
	static class OrderExpirationSchedulingConfiguration {

		@Bean
		OrderExpirationScheduler orderExpirationScheduler(OrderExpirationWorker orderExpirationWorker) {
			return new OrderExpirationScheduler(orderExpirationWorker);
		}

	}

}