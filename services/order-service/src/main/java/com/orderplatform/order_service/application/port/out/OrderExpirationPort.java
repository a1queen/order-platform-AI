package com.orderplatform.order_service.application.port.out;

import java.time.Instant;

public interface OrderExpirationPort {

	int expireCreatedOrders(Instant cutoff, Instant now, int batchSize);

}