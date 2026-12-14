package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPollerTest {

	private static final Instant NOW = Instant.parse("2026-06-01T12:00:00.123456789Z");
	private static final UUID FIRST_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID SECOND_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");

	private OutboxStore store;
	private OutboxEventSender sender;
	private OutboxPoller poller;

	@BeforeEach
	void setUp() {
		store = mock(OutboxStore.class);
		sender = mock(OutboxEventSender.class);
		poller = new OutboxPoller(
				store,
				sender,
				new OutboxRetryPolicy(5, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(60)),
				properties(5),
				Clock.fixed(NOW, ZoneOffset.UTC)
		);
	}

	@Test
	void emptyPollDoesNotSend() {
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class))).thenReturn(List.of());

		poller.pollOnce();

		verify(sender, never()).send(any(OutboxMessage.class));
	}

	@Test
	void publishesSequentiallyAndMarksAcknowledgedEventsWithMicrosecondClockTime() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		when(store.markPublished(eq(FIRST_ID), eq(first.claimedUntil()), any(Instant.class))).thenReturn(true);
		when(store.markPublished(eq(SECOND_ID), eq(second.claimedUntil()), any(Instant.class))).thenReturn(true);

		poller.pollOnce();

		var order = inOrder(sender, store);
		order.verify(sender).send(new OutboxMessage(
				"payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"
		));
		order.verify(store).markPublished(FIRST_ID, first.claimedUntil(), NOW.truncatedTo(ChronoUnit.MICROS));
		order.verify(sender).send(new OutboxMessage(
				"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
		));
		order.verify(store).markPublished(SECOND_ID, second.claimedUntil(), NOW.truncatedTo(ChronoUnit.MICROS));
	}

	@Test
	void retriesFailureWithCappedPolicyAndDefersLaterEventsForSameAggregate() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		when(store.markRetry(eq(FIRST_ID), eq(first.claimedUntil()), eq(1), any(Instant.class), eq("ACK_TIMEOUT")))
				.thenReturn(true);
		doThrow(new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));

		poller.pollOnce();

		Instant retryAt = NOW.truncatedTo(ChronoUnit.MICROS).plusSeconds(1);
		verify(store).markRetry(FIRST_ID, first.claimedUntil(), 1, retryAt, "ACK_TIMEOUT");
		verify(store).deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), retryAt);
		verify(sender, never()).send(new OutboxMessage(
				"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
		));
	}

	@Test
	void transitionsExhaustedFailureToFailedAndDefersSiblingUntilNextPoll() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 5);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		when(store.markFailed(eq(FIRST_ID), eq(first.claimedUntil()), eq(6), eq("SEND_FAILED"))).thenReturn(true);
		doThrow(new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));

		poller.pollOnce();

		verify(store).markFailed(FIRST_ID, first.claimedUntil(), 6, "SEND_FAILED");
		verify(store).deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), NOW.truncatedTo(ChronoUnit.MICROS));
	}

	@Test
	void doesNotRecordRetryOnInterruptAndAbortsRemainingBatch() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		doThrow(new OutboxPublishException(OutboxPublishException.Code.INTERRUPTED)).when(sender)
				.send(any(OutboxMessage.class));

		try {
			poller.pollOnce();
			verify(store, never()).markRetry(eq(FIRST_ID), any(Instant.class), eq(1), any(Instant.class), eq("INTERRUPTED"));
			verify(sender, never()).send(new OutboxMessage(
					"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
			));
		}
		finally {
			Thread.interrupted();
		}
	}

	private static ClaimedOutboxEvent claimed(UUID id, int retryCount) {
		return new ClaimedOutboxEvent(
				id,
				"Payment",
				ORDER_ID,
				id.equals(FIRST_ID) ? "payment.succeeded" : "payment.failed",
				1,
				"{\"payload\":true}",
				retryCount,
				NOW.plusSeconds(190).truncatedTo(ChronoUnit.MICROS),
				NOW.truncatedTo(ChronoUnit.MICROS)
		);
	}

	private static OutboxProperties properties(int maxRetries) {
		return new OutboxProperties(
				"payment.events",
				3,
				1,
				false,
				Duration.ofSeconds(1),
				20,
				maxRetries,
				Duration.ofSeconds(5),
				Duration.ofSeconds(3),
				new OutboxProperties.Backoff(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(60))
		);
	}

}