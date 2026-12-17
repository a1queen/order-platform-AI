package com.orderplatform.order_service.infrastructure.expiration;

import java.util.Objects;

import com.orderplatform.order_service.application.OrderExpirationWorker;
import org.springframework.scheduling.annotation.Scheduled;

public class OrderExpirationScheduler {

	private final OrderExpirationWorker orderExpirationWorker;

	public OrderExpirationScheduler(OrderExpirationWorker orderExpirationWorker) {
		this.orderExpirationWorker = Objects.requireNonNull(
				orderExpirationWorker,
				"orderExpirationWorker must not be null"
		);
	}

	@Scheduled(fixedDelayString = "${order.expiration.poll-interval:1000ms}")
	public void expireScheduled() {
		orderExpirationWorker.expireOnce();
	}

}