package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Duration;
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

	public void pollOnce() {
		Instant claimNow = micros(clock.instant());
		Instant leaseUntil = micros(claimNow.plus(properties.claimLease()));
		List<ClaimedOutboxEvent> claimed = outboxStore.claimNextBatch(
				properties.batchSize(),
				claimNow,
				leaseUntil
		);
		if (claimed.isEmpty()) {
			return;
		}

		Map<UUID, Instant> blockedAggregates = new HashMap<>();
		for (ClaimedOutboxEvent event : claimed) {
			if (Thread.currentThread().isInterrupted()) {
				log.warn(
						"Outbox batch stopped before event (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=INTERRUPTED)",
						event.id(), event.aggregateId(), event.eventType(), event.retryCount()
				);
				break;
			}

			Instant now = micros(clock.instant());
			Duration remainingLease = Duration.between(now, event.claimedUntil());
			if (remainingLease.compareTo(properties.perEventSendBudget()) < 0) {
				log.warn(
						"Outbox event deferred by lease budget (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=LEASE_BUDGET_LOW)",
						event.id(), event.aggregateId(), event.eventType(), event.retryCount()
				);
				break;
			}

			Instant blockedUntil = blockedAggregates.get(event.aggregateId());
			if (blockedUntil != null) {
				defer(event, blockedUntil);
				continue;
			}

			Throwable sendFailure = send(event);
			if (sendFailure == null) {
				try {
					if (!outboxStore.markPublished(event.id(), event.claimedUntil(), micros(clock.instant()))) {
						log.warn(
								"Acknowledged event failed lease fence (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STALE_LEASE)",
								event.id(), event.aggregateId(), event.eventType(), event.retryCount()
						);
					}
				}
				catch (RuntimeException ex) {
					log.error(
							"Acknowledged event status write failed (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STATUS_WRITE_FAILED, exceptionType={})",
							event.id(), event.aggregateId(), event.eventType(), event.retryCount(), ex.getClass().getSimpleName(), ex
					);
				}
				continue;
			}

			if (isInterrupted(sendFailure)) {
				Thread.currentThread().interrupt();
				log.warn(
						"Outbox send interrupted (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=INTERRUPTED)",
						event.id(), event.aggregateId(), event.eventType(), event.retryCount()
				);
				break;
			}

			Instant failureNow = micros(clock.instant());
			OutboxRetryPolicy.FailureDecision decision = retryPolicy.evaluateFailure(
					event.retryCount(),
					sendFailure,
					failureNow
			);
			if (decision.exhausted()) {
				boolean transitioned = false;
				boolean statusWriteFailed = false;
				try {
					transitioned = outboxStore.markFailed(
							event.id(),
							event.claimedUntil(),
							decision.newRetryCount(),
							decision.lastError()
					);
				}
				catch (RuntimeException ex) {
					statusWriteFailed = true;
					log.error(
							"Terminal status write failed (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STATUS_WRITE_FAILED, exceptionType={})",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount(), ex.getClass().getSimpleName(), ex
					);
				}
				blockedAggregates.put(event.aggregateId(), transitioned ? failureNow : event.claimedUntil());
				if (transitioned) {
					log.error(
							"Outbox retries exhausted (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode={})",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount(), decision.lastError()
					);
				}
				else if (!statusWriteFailed) {
					log.warn(
							"Terminal status lease fence rejected (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STALE_LEASE)",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount()
					);
				}
			}
			else {
				boolean transitioned = false;
				boolean statusWriteFailed = false;
				try {
					transitioned = outboxStore.markRetry(
							event.id(),
							event.claimedUntil(),
							decision.newRetryCount(),
							decision.nextAttemptAt(),
							decision.lastError()
					);
				}
				catch (RuntimeException ex) {
					statusWriteFailed = true;
					log.error(
							"Retry status write failed (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STATUS_WRITE_FAILED, exceptionType={})",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount(), ex.getClass().getSimpleName(), ex
					);
				}
				blockedAggregates.put(
						event.aggregateId(),
						transitioned ? decision.nextAttemptAt() : event.claimedUntil()
				);
				if (transitioned) {
					log.warn(
							"Outbox retry scheduled (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode={})",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount(), decision.lastError()
					);
				}
				else if (!statusWriteFailed) {
					log.warn(
							"Retry status lease fence rejected (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STALE_LEASE)",
							event.id(), event.aggregateId(), event.eventType(), decision.newRetryCount()
					);
				}
			}
		}
	}

	private Throwable send(ClaimedOutboxEvent event) {
		try {
			eventSender.send(new OutboxMessage(
					properties.topic(),
					event.id(),
					event.aggregateId(),
					event.eventType(),
					event.schemaVersion(),
					event.payload()
			));
			return null;
		}
		catch (RuntimeException failure) {
			return failure;
		}
	}

	private void defer(ClaimedOutboxEvent event, Instant deferredUntil) {
		try {
			if (!outboxStore.deferAfterAggregateFailure(event.id(), event.claimedUntil(), deferredUntil)) {
				log.debug(
						"Aggregate deferral lease fence rejected (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STALE_LEASE)",
						event.id(), event.aggregateId(), event.eventType(), event.retryCount()
				);
			}
		}
		catch (RuntimeException ex) {
			log.error(
					"Aggregate deferral failed (outboxEventId={}, aggregateId={}, eventType={}, retryCount={}, failureCode=STATUS_WRITE_FAILED, exceptionType={})",
					event.id(), event.aggregateId(), event.eventType(), event.retryCount(), ex.getClass().getSimpleName(), ex
			);
		}
	}

	private static boolean isInterrupted(Throwable failure) {
		return Thread.currentThread().isInterrupted()
				|| (failure instanceof OutboxPublishException publishException
						&& publishException.code() == OutboxPublishException.Code.INTERRUPTED);
	}

	private static Instant micros(Instant instant) {
		return instant.truncatedTo(ChronoUnit.MICROS);
	}

}