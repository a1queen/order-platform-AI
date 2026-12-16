package com.orderplatform.order_service.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import com.orderplatform.order_service.application.port.out.OrderExpirationPort;

public final class OrderExpirationWorker {

	private final OrderExpirationPort orderExpirationPort;
	private final Clock clock;
	private final Duration ttl;
	private final int batchSize;
	private final boolean enabled;

	public OrderExpirationWorker(
			OrderExpirationPort orderExpirationPort,
			Clock clock,
			Duration ttl,
			int batchSize,
			boolean enabled
	) {
		this.orderExpirationPort = Objects.requireNonNull(orderExpirationPort, "orderExpirationPort must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
		this.ttl = Objects.requireNonNull(ttl, "ttl must not be null");
		if (ttl.isZero() || ttl.isNegative()) {
			throw new IllegalArgumentException("ttl must be positive");
		}
		if (batchSize < 1) {
			throw new IllegalArgumentException("batchSize must be at least 1");
		}
		this.batchSize = batchSize;
		this.enabled = enabled;
	}

	public int expireOnce() {
		if (!enabled) {
			return 0;
		}

		Instant now = clock.instant();
		return orderExpirationPort.expireCreatedOrders(now.minus(ttl), now, batchSize);
	}

}