package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OutboxPoller {

	private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

	private final OutboxStore outboxStore;
	private final OutboxEventSender eventSender;
	private final OutboxRetryPolicy retryPolicy;
	private final OutboxProperties properties;
	private final Clock clock;

	public OutboxPoller(
			OutboxStore outboxStore,
			OutboxEventSender eventSender,
			OutboxRetryPolicy retryPolicy,
			OutboxProperties properties,
			Clock clock
	) {
		this.outboxStore = Objects.requireNonNull(outboxStore, "outboxStore must not be null");
		this.eventSender = Objects.requireNonNull(eventSender, "eventSender must not be null");
		this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy must not be null");
		this.properties = Objects.requireNonNull(properties, "properties must not be null");
		this.clock = Objects.requireNonNull(clock, "clock must not be null");
	}

	public PollResult pollOnce() {
		Instant claimNow = clock.instant().truncatedTo(ChronoUnit.MICROS);
		Instant leaseUntil = claimNow.plus(properties.claimLease()).truncatedTo(ChronoUnit.MICROS);

		List<ClaimedOutboxEvent> claimed = outboxStore.claimNextBatch(properties.batchSize(), claimNow, leaseUntil);
		if (claimed.isEmpty()) {
			return PollResult.EMPTY;
		}

		Map<UUID, Instant> failedAggregateBlockedUntil = new HashMap<>();
		int published = 0;
		int retried = 0;
		int failed = 0;
		int deferred = 0;

		for (ClaimedOutboxEvent event : claimed) {
			Instant blockedUntil = failedAggregateBlockedUntil.get(event.aggregateId());
			if (blockedUntil != null) {
				if (outboxStore.deferAfterAggregateFailure(event.id(), leaseUntil, blockedUntil)) {
					deferred++;
				}
				else {
					log.debug("Skipped deferring outbox event {} due to lease fencing", event.id());
				}
				continue;
			}

			OutboxMessage message = new OutboxMessage(
					event.id(),
					properties.topic(),
					event.aggregateId(),
					event.eventType(),
					event.schemaVersion(),
					event.payload()
			);

			try {
				eventSender.send(message);
				Instant publishedAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
				if (outboxStore.markPublished(event.id(), publishedAt)) {
					published++;
				}
				else {
					log.debug("Outbox event {} was already transitioned before markPublished", event.id());
				}
			}
			catch (Exception ex) {
				Instant failureNow = clock.instant().truncatedTo(ChronoUnit.MICROS);
				OutboxRetryPolicy.FailureDecision decision = retryPolicy.evaluateFailure(
						event.retryCount(),
						ex,
						failureNow
				);

				if (decision.exhausted()) {
					failedAggregateBlockedUntil.put(event.aggregateId(), failureNow);
					if (outboxStore.markFailed(
							event.id(),
							leaseUntil,
							decision.newRetryCount(),
							decision.lastError()
					)) {
						failed++;
						log.error(
								"Outbox event {} (type={}, aggregateId={}) exhausted retries ({}) and transitioned to FAILED: {}",
								event.id(),
								event.eventType(),
								event.aggregateId(),
								decision.newRetryCount(),
								decision.lastError()
						);
					}
					else {
						log.debug("Skipped stale FAILED transition for outbox event {} due to lease fencing", event.id());
					}
				}
				else {
					failedAggregateBlockedUntil.put(event.aggregateId(), decision.nextAttemptAt());
					if (outboxStore.markRetry(
							event.id(),
							leaseUntil,
							decision.newRetryCount(),
							decision.nextAttemptAt(),
							decision.lastError()
					)) {
						retried++;
						log.warn(
								"Failed to publish outbox event {} (type={}, aggregateId={}), scheduled retry {} at {}: {}",
								event.id(),
								event.eventType(),
								event.aggregateId(),
								decision.newRetryCount(),
								decision.nextAttemptAt(),
								decision.lastError()
						);
					}
					else {
						log.debug("Skipped stale retry update for outbox event {} due to lease fencing", event.id());
					}
				}
			}
		}

		return new PollResult(claimed.size(), published, retried, failed, deferred);
	}

	public record PollResult(
			int claimed,
			int published,
			int retried,
			int failed,
			int deferred
	) {

		public static final PollResult EMPTY = new PollResult(0, 0, 0, 0, 0);

	}

}
