package com.orderplatform.order_service.infrastructure.retention;

import java.util.Objects;

import com.orderplatform.order_service.application.OrderRetentionWorker;
import org.springframework.scheduling.annotation.Scheduled;

public class OrderRetentionScheduler {

	private final OrderRetentionWorker orderRetentionWorker;

	public OrderRetentionScheduler(OrderRetentionWorker orderRetentionWorker) {
		this.orderRetentionWorker = Objects.requireNonNull(orderRetentionWorker, "orderRetentionWorker must not be null");
	}

	@Scheduled(fixedDelayString = "${order.retention.poll-interval:1h}")
	public void pruneScheduled() {
		orderRetentionWorker.pruneOnce();
	}

}