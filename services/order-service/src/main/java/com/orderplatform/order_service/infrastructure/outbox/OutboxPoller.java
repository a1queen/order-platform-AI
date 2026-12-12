package com.orderplatform.order_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import org.apache.kafka.common.errors.InterruptException;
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
			if (Thread.currentThread().isInterrupted()) {
				log.warn("Outbox poller thread is interrupted; aborting remaining batch before event {}", event.id());
				break;
			}

			Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
			Duration remainingLease = Duration.between(now, leaseUntil);
			if (remainingLease.compareTo(properties.perEventSendBudget()) < 0) {
				log.warn(
						"Stopping outbox batch early before event {} because remaining lease ({}) is below per-event send budget ({})",
						event.id(),
						remainingLease,
						properties.perEventSendBudget()
				);
				break;
			}

			Instant blockedUntil = failedAggregateBlockedUntil.get(event.aggregateId());
			if (blockedUntil != null) {
				try {
					if (outboxStore.deferAfterAggregateFailure(event.id(), leaseUntil, blockedUntil)) {
						deferred++;
					}
					else {
						log.debug("Skipped deferring outbox event {} due to lease fencing", event.id());
					}
				}
				catch (Exception storeEx) {
					log.error(
							"Failed to defer outbox event {} (aggregateId={}) after earlier aggregate failure; continuing batch",
							event.id(),
							event.aggregateId(),
							storeEx
					);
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

			Exception sendFailure = null;
			try {
				eventSender.send(message);
			}
			catch (Exception ex) {
				sendFailure = ex;
			}

			if (sendFailure == null) {
				try {
					Instant publishedAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
					if (outboxStore.markPublished(event.id(), publishedAt)) {
						published++;
					}
					else {
						log.warn(
								"Outbox event {} (type={}, aggregateId={}) was already transitioned before markPublished",
								event.id(),
								event.eventType(),
								event.aggregateId()
						);
					}
				}
				catch (Exception storeEx) {
					log.error(
							"Outbox event {} (type={}, aggregateId={}) was already published to Kafka, but markPublished failed; "
									+ "relying on lease expiry for at-least-once recovery",
							event.id(),
							event.eventType(),
							event.aggregateId(),
							storeEx
					);
				}
				continue;
			}

			if (isInterrupted(sendFailure)) {
				Thread.currentThread().interrupt();
				log.warn(
						"Outbox poller interrupted while publishing event {} (type={}, aggregateId={}); "
								+ "aborting remaining batch without recording failure",
						event.id(),
						event.eventType(),
						event.aggregateId()
				);
				break;
			}

			Instant failureNow = clock.instant().truncatedTo(ChronoUnit.MICROS);
			OutboxRetryPolicy.FailureDecision decision = retryPolicy.evaluateFailure(
					event.retryCount(),
					sendFailure,
					failureNow
			);

			if (decision.exhausted()) {
				try {
					if (outboxStore.markFailed(
							event.id(),
							leaseUntil,
							decision.newRetryCount(),
							decision.lastError()
					)) {
						failed++;
						// Terminal FAILED intentionally defers sibling events only to failureNow so they can be
						// attempted on the next poll instead of causing permanent head-of-line blocking.
						failedAggregateBlockedUntil.put(event.aggregateId(), failureNow);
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
				catch (Exception storeEx) {
					log.error(
							"Failed to persist terminal FAILED state for outbox event {} (aggregateId={}); continuing batch",
							event.id(),
							event.aggregateId(),
							storeEx
					);
				}
			}
			else {
				try {
					if (outboxStore.markRetry(
							event.id(),
							leaseUntil,
							decision.newRetryCount(),
							decision.nextAttemptAt(),
							decision.lastError()
					)) {
						retried++;
						failedAggregateBlockedUntil.put(event.aggregateId(), decision.nextAttemptAt());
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
				catch (Exception storeEx) {
					log.error(
							"Failed to schedule retry for outbox event {} (aggregateId={}); continuing batch",
							event.id(),
							event.aggregateId(),
							storeEx
					);
				}
			}
		}

		return new PollResult(claimed.size(), published, retried, failed, deferred);
	}

	private static boolean isInterrupted(Throwable error) {
		if (Thread.currentThread().isInterrupted()) {
			return true;
		}
		Throwable current = error;
		while (current != null) {
			if (current instanceof InterruptedException || current instanceof InterruptException) {
				return true;
			}
			Throwable cause = current.getCause();
			if (cause == current) {
				break;
			}
			current = cause;
		}
		return false;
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
