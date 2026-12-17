package com.orderplatform.payment_service.application.port.out;

import java.time.Instant;

public interface PaymentRetentionPort {

	int deletePublishedOutboxBatch(Instant cutoff, int batchSize);

	int deleteProcessedEventsBatch(Instant cutoff, int batchSize);

}