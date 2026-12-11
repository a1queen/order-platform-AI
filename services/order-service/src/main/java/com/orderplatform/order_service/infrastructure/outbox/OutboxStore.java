package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxStore {

	List<ClaimedOutboxEvent> claimNextBatch(int batchSize, Instant now, Instant leaseUntil);

	boolean markPublished(UUID id, Instant publishedAt);

	boolean markRetry(
			UUID id,
			Instant claimedUntil,
			int newRetryCount,
			Instant nextAttemptAt,
			String lastError
	);

	boolean markFailed(
			UUID id,
			Instant claimedUntil,
			int newRetryCount,
			String lastError
	);

	boolean deferAfterAggregateFailure(
			UUID id,
			Instant claimedUntil,
			Instant deferredUntil
	);

}
