package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPollerTest {

	private static final Instant NOW = Instant.parse("2026-06-01T12:00:00.123456789Z");
	private static final UUID FIRST_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID SECOND_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final UUID THIRD_ID = UUID.fromString("44444444-4444-4444-4444-444444444444");
	private static final UUID ORDER_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID OTHER_ORDER_ID = UUID.fromString("55555555-5555-5555-5555-555555555555");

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

	@Test
	void logsStoreExceptionWhenMarkPublishedFailsAndContinuesBatch() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		Instant publishedAt = NOW.truncatedTo(ChronoUnit.MICROS);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		when(store.markPublished(FIRST_ID, first.claimedUntil(), publishedAt))
				.thenThrow(new IllegalStateException("publish status write failed"));
		when(store.markPublished(SECOND_ID, second.claimedUntil(), publishedAt)).thenReturn(true);

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			poller.pollOnce();

			verify(sender).send(new OutboxMessage(
					"payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"
			));
			verify(sender).send(new OutboxMessage(
					"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
			));
			verify(store).markPublished(SECOND_ID, second.claimedUntil(), publishedAt);
			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.getFirst();
			assertThat(event.getLevel()).isEqualTo(Level.ERROR);
			assertThat(event.getFormattedMessage())
					.contains(
							"Acknowledged event status write failed",
							"outboxEventId=" + FIRST_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.succeeded",
							"retryCount=0",
							"failureCode=STATUS_WRITE_FAILED",
							"exceptionType=IllegalStateException"
					)
					.doesNotContain("{\"payload\":true}");
			assertThat(event.getThrowableProxy()).isNotNull();
			assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
			assertThat(event.getThrowableProxy().getMessage()).isEqualTo("publish status write failed");
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	@Test
	void logsStoreExceptionWhenMarkRetryFailsAndDefersSiblingUntilLeaseExpiry() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		doThrow(new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));
		when(store.markRetry(eq(FIRST_ID), eq(first.claimedUntil()), eq(1), any(Instant.class), eq("ACK_TIMEOUT")))
				.thenThrow(new IllegalStateException("retry status write failed"));
		when(store.deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil())).thenReturn(true);

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			poller.pollOnce();

			verify(store).deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil());
			verify(sender, never()).send(new OutboxMessage(
					"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
			));
			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.getFirst();
			assertThat(event.getLevel()).isEqualTo(Level.ERROR);
			assertThat(event.getFormattedMessage())
					.contains(
							"Retry status write failed",
							"outboxEventId=" + FIRST_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.succeeded",
							"retryCount=1",
							"failureCode=STATUS_WRITE_FAILED",
							"exceptionType=IllegalStateException"
					)
					.doesNotContain("{\"payload\":true}", "STALE_LEASE");
			assertThat(event.getThrowableProxy()).isNotNull();
			assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
			assertThat(event.getThrowableProxy().getMessage()).isEqualTo("retry status write failed");
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	@Test
	void logsStoreExceptionWhenMarkFailedFailsAndDefersSiblingUntilLeaseExpiry() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 5);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		doThrow(new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));
		when(store.markFailed(FIRST_ID, first.claimedUntil(), 6, "SEND_FAILED"))
				.thenThrow(new IllegalStateException("terminal status write failed"));
		when(store.deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil())).thenReturn(true);

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			poller.pollOnce();

			verify(store).deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil());
			verify(sender, never()).send(new OutboxMessage(
					"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
			));
			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.getFirst();
			assertThat(event.getLevel()).isEqualTo(Level.ERROR);
			assertThat(event.getFormattedMessage())
					.contains(
							"Terminal status write failed",
							"outboxEventId=" + FIRST_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.succeeded",
							"retryCount=6",
							"failureCode=STATUS_WRITE_FAILED",
							"exceptionType=IllegalStateException"
					)
					.doesNotContain("{\"payload\":true}", "STALE_LEASE");
			assertThat(event.getThrowableProxy()).isNotNull();
			assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
			assertThat(event.getThrowableProxy().getMessage()).isEqualTo("terminal status write failed");
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	@Test
	void logsStoreExceptionWhenAggregateDeferralFailsAndContinuesIndependentAggregates() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, ORDER_ID, "payment.succeeded", 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, ORDER_ID, "payment.failed", 0);
		ClaimedOutboxEvent third = claimed(THIRD_ID, OTHER_ORDER_ID, "payment.succeeded", 0);
		Instant publishedAt = NOW.truncatedTo(ChronoUnit.MICROS);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second, third));
		doThrow(new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));
		when(store.markRetry(eq(FIRST_ID), eq(first.claimedUntil()), eq(1), any(Instant.class), eq("ACK_TIMEOUT")))
				.thenReturn(true);
		when(store.deferAfterAggregateFailure(eq(SECOND_ID), eq(second.claimedUntil()), any(Instant.class)))
				.thenThrow(new IllegalStateException("deferral write failed"));
		when(store.markPublished(THIRD_ID, third.claimedUntil(), publishedAt)).thenReturn(true);

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			poller.pollOnce();

			verify(sender, never()).send(new OutboxMessage(
					"payment.events", SECOND_ID, ORDER_ID, "payment.failed", 1, "{\"payload\":true}"
			));
			verify(sender).send(new OutboxMessage(
					"payment.events", THIRD_ID, OTHER_ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"
			));
			verify(store).markPublished(THIRD_ID, third.claimedUntil(), publishedAt);
			assertThat(appender.list).hasSize(2);
			assertThat(appender.list.get(0).getLevel()).isEqualTo(Level.WARN);
			assertThat(appender.list.get(0).getFormattedMessage()).contains("Outbox retry scheduled");
			ILoggingEvent event = appender.list.get(1);
			assertThat(event.getLevel()).isEqualTo(Level.ERROR);
			assertThat(event.getFormattedMessage())
					.contains(
							"Aggregate deferral failed",
							"outboxEventId=" + SECOND_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.failed",
							"retryCount=0",
							"failureCode=STATUS_WRITE_FAILED",
							"exceptionType=IllegalStateException"
					)
					.doesNotContain("{\"payload\":true}");
			assertThat(event.getThrowableProxy()).isNotNull();
			assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
			assertThat(event.getThrowableProxy().getMessage()).isEqualTo("deferral write failed");
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	@Test
	void logsStaleLeaseWarningWhenMarkRetryOrMarkFailedReturnsFalse() {
		ClaimedOutboxEvent first = claimed(FIRST_ID, 0);
		ClaimedOutboxEvent second = claimed(SECOND_ID, 0);
		when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
				.thenReturn(List.of(first, second));
		doThrow(new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT)).when(sender)
				.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));
		when(store.markRetry(eq(FIRST_ID), eq(first.claimedUntil()), eq(1), any(Instant.class), eq("ACK_TIMEOUT")))
				.thenReturn(false);
		when(store.deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil())).thenReturn(true);

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPoller.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			poller.pollOnce();

			verify(store).deferAfterAggregateFailure(SECOND_ID, second.claimedUntil(), first.claimedUntil());
			assertThat(appender.list).hasSize(1);
			ILoggingEvent retryStaleEvent = appender.list.getFirst();
			assertThat(retryStaleEvent.getLevel()).isEqualTo(Level.WARN);
			assertThat(retryStaleEvent.getFormattedMessage())
					.contains(
							"Retry status lease fence rejected",
							"outboxEventId=" + FIRST_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.succeeded",
							"retryCount=1",
							"failureCode=STALE_LEASE"
					);
			assertThat(retryStaleEvent.getThrowableProxy()).isNull();

			appender.list.clear();
			ClaimedOutboxEvent exhausted = claimed(FIRST_ID, 5);
			ClaimedOutboxEvent sibling = claimed(SECOND_ID, 0);
			when(store.claimNextBatch(anyInt(), any(Instant.class), any(Instant.class)))
					.thenReturn(List.of(exhausted, sibling));
			doThrow(new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED)).when(sender)
					.send(new OutboxMessage("payment.events", FIRST_ID, ORDER_ID, "payment.succeeded", 1, "{\"payload\":true}"));
			when(store.markFailed(FIRST_ID, exhausted.claimedUntil(), 6, "SEND_FAILED")).thenReturn(false);
			when(store.deferAfterAggregateFailure(SECOND_ID, sibling.claimedUntil(), exhausted.claimedUntil()))
					.thenReturn(true);

			poller.pollOnce();

			verify(store, times(2)).deferAfterAggregateFailure(SECOND_ID, sibling.claimedUntil(), exhausted.claimedUntil());
			assertThat(appender.list).hasSize(1);
			ILoggingEvent terminalStaleEvent = appender.list.getFirst();
			assertThat(terminalStaleEvent.getLevel()).isEqualTo(Level.WARN);
			assertThat(terminalStaleEvent.getFormattedMessage())
					.contains(
							"Terminal status lease fence rejected",
							"outboxEventId=" + FIRST_ID,
							"aggregateId=" + ORDER_ID,
							"eventType=payment.succeeded",
							"retryCount=6",
							"failureCode=STALE_LEASE"
					);
			assertThat(terminalStaleEvent.getThrowableProxy()).isNull();
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	private static ClaimedOutboxEvent claimed(UUID id, int retryCount) {
		return claimed(
				id,
				ORDER_ID,
				id.equals(FIRST_ID) ? "payment.succeeded" : "payment.failed",
				retryCount
		);
	}

	private static ClaimedOutboxEvent claimed(UUID id, UUID aggregateId, String eventType, int retryCount) {
		return new ClaimedOutboxEvent(
				id,
				"Payment",
				aggregateId,
				eventType,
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