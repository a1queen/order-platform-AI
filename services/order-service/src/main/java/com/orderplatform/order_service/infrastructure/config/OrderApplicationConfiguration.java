package com.orderplatform.order_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.order_service.application.CreateOrderService;
import com.orderplatform.order_service.application.GetOrderService;
import com.orderplatform.order_service.application.OrderRequestHasher;
import com.orderplatform.order_service.application.port.OrderRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class OrderApplicationConfiguration {

	@Bean
	@ConditionalOnMissingBean(Clock.class)
	Clock clock() {
		return Clock.systemUTC();
	}

	@Bean
	OrderRequestHasher orderRequestHasher() {
		return new OrderRequestHasher();
	}

	@Bean
	CreateOrderService createOrderService(
			OrderRepository orderRepository,
			OrderRequestHasher orderRequestHasher,
			Clock clock
	) {
		return new CreateOrderService(orderRepository, orderRequestHasher, clock);
	}

	@Bean
	GetOrderService getOrderService(OrderRepository orderRepository) {
		return new GetOrderService(orderRepository);
	}

}
