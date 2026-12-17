package com.orderplatform.order_service.application.port.out;

import java.time.Instant;

public interface OrderRetentionPort {

	int deletePublishedOutboxBatch(Instant cutoff, int batchSize);

	int deleteProcessedEventsBatch(Instant cutoff, int batchSize);

}