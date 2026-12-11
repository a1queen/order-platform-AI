package com.orderplatform.order_service.infrastructure.outbox;

import java.util.Objects;

import org.springframework.scheduling.annotation.Scheduled;

public class OutboxPollerScheduler {

	private final OutboxPoller outboxPoller;

	public OutboxPollerScheduler(OutboxPoller outboxPoller) {
		this.outboxPoller = Objects.requireNonNull(outboxPoller, "outboxPoller must not be null");
	}

	@Scheduled(fixedDelayString = "${order.outbox.poll-interval:1000ms}")
	public void pollScheduled() {
		outboxPoller.pollOnce();
	}

}
