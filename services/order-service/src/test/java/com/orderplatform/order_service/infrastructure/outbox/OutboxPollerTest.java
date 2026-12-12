package com.orderplatform.order_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPollerTest {

	private static final Instant FIXED_NOW = Instant.parse("2026-05-01T12:00:00.000000Z");
	private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_NOW, ZoneOffset.UTC);

	private static final OutboxProperties PROPERTIES = new OutboxProperties(
			"order.events",
			3,
			1,
			false,
			Duration.ofSeconds(1),
			10,
			3,
			Duration.ofSeconds(2),
			Duration.ofSeconds(3),
			new OutboxProperties.Backoff(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(60))
	);

	@Test
	void returnsEmptyResultWithoutCallingSenderWhenNoPendingEventsAreDue() {
		FakeOutboxStore store = new FakeOutboxStore();
		List<OutboxMessage> sent = new ArrayList<>();
		OutboxPoller poller = new OutboxPoller(
				store,
				sent::add,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(OutboxPoller.PollResult.EMPTY);
		assertThat(sent).isEmpty();
	}

	@Test
	void claimsDueEventsSendsMessagesAndMarksEachPublished() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID eventId = UUID.fromString("11111111-2222-3333-4444-555555555555");
		UUID orderId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
		String jsonPayload = "{\"eventId\":\"" + eventId + "\"}";
		store.enqueue(new ClaimedOutboxEvent(
				eventId,
				"Order",
				orderId,
				"order.created",
				1,
				jsonPayload,
				0,
				FIXED_NOW,
				FIXED_NOW
		));

		List<OutboxMessage> sent = new ArrayList<>();
		OutboxPoller poller = new OutboxPoller(
				store,
				sent::add,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(1, 1, 0, 0, 0));
		assertThat(store.lastLeaseUntil).isEqualTo(FIXED_NOW.plus(PROPERTIES.claimLease()));
		assertThat(sent).containsExactly(new OutboxMessage(
				eventId,
				"order.events",
				orderId,
				"order.created",
				1,
				jsonPayload
		));
		assertThat(store.publishedAtById).containsEntry(eventId, FIXED_NOW);
	}

	@Test
	void schedulesRetryOrTerminalFailedWithLeaseFencingAndDefersSameAggregateWithoutIncrementingRetryCount() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-0000-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-0000-0000-0000-000000000002");
		UUID aggregateExhausted = UUID.fromString("cccccccc-0000-0000-0000-000000000003");

		UUID eventA1 = UUID.fromString("00000000-0000-0000-0000-0000000000a1");
		UUID eventA2 = UUID.fromString("00000000-0000-0000-0000-0000000000a2");
		UUID eventB1 = UUID.fromString("00000000-0000-0000-0000-0000000000b1");
		UUID eventExhausted = UUID.fromString("00000000-0000-0000-0000-0000000000c1");

		store.enqueue(new ClaimedOutboxEvent(eventA1, "Order", aggregateA, "order.created", 1, "{}", 1, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventA2, "Order", aggregateA, "order.paid", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB1, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventExhausted, "Order", aggregateExhausted, "order.created", 1, "{}", 3, FIXED_NOW, FIXED_NOW));

		List<UUID> attemptedEventIds = new ArrayList<>();
		OutboxEventSender sender = message -> {
			attemptedEventIds.add(message.eventId());
			if (message.eventId().equals(eventA1)) {
				throw new IllegalStateException("Transient Kafka timeout");
			}
			if (message.eventId().equals(eventExhausted)) {
				throw new IllegalStateException("Final retry failure");
			}
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				sender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(4, 1, 1, 1, 1));
		assertThat(attemptedEventIds).containsExactly(eventA1, eventB1, eventExhausted);

		Instant expectedLeaseUntil = FIXED_NOW.plus(PROPERTIES.claimLease());
		FakeOutboxStore.RetryRecord retryA1 = store.retriesById.get(eventA1);
		assertThat(retryA1).isNotNull();
		assertThat(retryA1.claimedUntil()).isEqualTo(expectedLeaseUntil);
		assertThat(retryA1.newRetryCount()).isEqualTo(2);
		assertThat(retryA1.nextAttemptAt()).isEqualTo(FIXED_NOW.plusSeconds(2));
		assertThat(retryA1.lastError()).isEqualTo("java.lang.IllegalStateException: Transient Kafka timeout");

		FakeOutboxStore.DeferRecord deferredA2 = store.deferredById.get(eventA2);
		assertThat(deferredA2).isNotNull();
		assertThat(deferredA2.claimedUntil()).isEqualTo(expectedLeaseUntil);
		assertThat(deferredA2.deferredUntil()).isEqualTo(retryA1.nextAttemptAt());
		assertThat(store.retriesById).doesNotContainKey(eventA2);
		assertThat(store.failedById).doesNotContainKey(eventA2);

		assertThat(store.publishedAtById).containsEntry(eventB1, FIXED_NOW);

		FakeOutboxStore.FailedRecord failedC1 = store.failedById.get(eventExhausted);
		assertThat(failedC1).isNotNull();
		assertThat(failedC1.claimedUntil()).isEqualTo(expectedLeaseUntil);
		assertThat(failedC1.newRetryCount()).isEqualTo(4);
		assertThat(failedC1.lastError()).isEqualTo("java.lang.IllegalStateException: Final retry failure");
	}

	@Test
	void markPublishedDbExceptionDoesNotTriggerRetryOrFailedAndContinuesRemainingBatch() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-1111-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-1111-0000-0000-000000000002");
		UUID eventA = UUID.fromString("00000000-1111-0000-0000-0000000000a1");
		UUID eventB = UUID.fromString("00000000-1111-0000-0000-0000000000b1");

		// eventA is on its final retry: a misclassified catch would permanently transition it to FAILED.
		store.enqueue(new ClaimedOutboxEvent(eventA, "Order", aggregateA, "order.created", 1, "{}", 3, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.throwOnMarkPublished.add(eventA);

		List<UUID> sentIds = new ArrayList<>();
		OutboxPoller poller = new OutboxPoller(
				store,
				message -> sentIds.add(message.eventId()),
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 1, 0, 0, 0));
		assertThat(sentIds).containsExactly(eventA, eventB);
		assertThat(store.retriesById).isEmpty();
		assertThat(store.failedById).isEmpty();
		assertThat(store.publishedAtById).containsOnlyKeys(eventB);
	}

	@Test
	void threadInterruptionBreaksOutOfBatchImmediatelyWithoutBurningRetries() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-2222-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-2222-0000-0000-000000000002");
		UUID eventA = UUID.fromString("00000000-2222-0000-0000-0000000000a1");
		UUID eventB = UUID.fromString("00000000-2222-0000-0000-0000000000b1");

		store.enqueue(new ClaimedOutboxEvent(eventA, "Order", aggregateA, "order.created", 1, "{}", 3, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));

		List<UUID> attemptedIds = new ArrayList<>();
		OutboxEventSender interruptingSender = message -> {
			attemptedIds.add(message.eventId());
			Thread.currentThread().interrupt();
			throw new OutboxPublishException("Interrupted while waiting for Kafka broker acknowledgment", new InterruptedException("shutdown"));
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				interruptingSender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		try {
			OutboxPoller.PollResult result = poller.pollOnce();

			assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 0, 0, 0, 0));
			assertThat(attemptedIds).containsExactly(eventA);
			assertThat(store.retriesById).isEmpty();
			assertThat(store.failedById).isEmpty();
			assertThat(store.deferredById).isEmpty();
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally {
			Thread.interrupted();
		}
	}

	@Test
	void kafkaInterruptExceptionCauseAbortsBatchWithoutBurningRetries() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-2223-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-2223-0000-0000-000000000002");
		UUID eventA = UUID.fromString("00000000-2223-0000-0000-0000000000a1");
		UUID eventB = UUID.fromString("00000000-2223-0000-0000-0000000000b1");

		store.enqueue(new ClaimedOutboxEvent(eventA, "Order", aggregateA, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));

		List<UUID> attemptedIds = new ArrayList<>();
		OutboxEventSender sender = message -> {
			attemptedIds.add(message.eventId());
			throw new OutboxPublishException("Interrupted during send", new InterruptException("Kafka producer interrupted"));
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				sender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		try {
			OutboxPoller.PollResult result = poller.pollOnce();

			assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 0, 0, 0, 0));
			assertThat(attemptedIds).containsExactly(eventA);
			assertThat(store.retriesById).isEmpty();
			assertThat(store.failedById).isEmpty();
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally {
			Thread.interrupted();
		}
	}

	@Test
	void fencedMarkRetryDoesNotBlockSiblingEventsForSameAggregate() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-3333-0000-0000-000000000001");
		UUID eventA1 = UUID.fromString("00000000-3333-0000-0000-0000000000a1");
		UUID eventA2 = UUID.fromString("00000000-3333-0000-0000-0000000000a2");

		store.enqueue(new ClaimedOutboxEvent(eventA1, "Order", aggregateA, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventA2, "Order", aggregateA, "order.paid", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.fencedMarkRetryIds.add(eventA1);

		List<UUID> attemptedIds = new ArrayList<>();
		OutboxEventSender sender = message -> {
			attemptedIds.add(message.eventId());
			if (message.eventId().equals(eventA1)) {
				throw new IllegalStateException("Transient timeout");
			}
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				sender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 1, 0, 0, 0));
		assertThat(attemptedIds).containsExactly(eventA1, eventA2);
		assertThat(store.deferredById).isEmpty();
		assertThat(store.publishedAtById).containsEntry(eventA2, FIXED_NOW);
	}

	@Test
	void stopsProcessingBatchEarlyWhenApproachingLeaseExpiry() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-4444-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-4444-0000-0000-000000000002");
		UUID eventA = UUID.fromString("00000000-4444-0000-0000-0000000000a1");
		UUID eventB = UUID.fromString("00000000-4444-0000-0000-0000000000b1");

		store.enqueue(new ClaimedOutboxEvent(eventA, "Order", aggregateA, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));

		MutableTestClock clock = new MutableTestClock(FIXED_NOW);
		Instant leaseUntil = FIXED_NOW.plus(PROPERTIES.claimLease());

		List<UUID> attemptedIds = new ArrayList<>();
		OutboxEventSender slowSender = message -> {
			attemptedIds.add(message.eventId());
			// Advance clock so remaining lease drops below sendTimeout (and perEventSendBudget)
			clock.setInstant(leaseUntil.minus(PROPERTIES.sendTimeout()).plusMillis(1));
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				slowSender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				clock
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 1, 0, 0, 0));
		assertThat(attemptedIds).containsExactly(eventA);
		assertThat(store.publishedAtById).containsOnlyKeys(eventA);
		assertThat(store.retriesById).isEmpty();
		assertThat(store.failedById).isEmpty();
	}

	@Test
	void storeExceptionDuringMarkRetryDoesNotAbortRemainingClaimedEvents() {
		FakeOutboxStore store = new FakeOutboxStore();
		UUID aggregateA = UUID.fromString("aaaaaaaa-5555-0000-0000-000000000001");
		UUID aggregateB = UUID.fromString("bbbbbbbb-5555-0000-0000-000000000002");
		UUID eventA = UUID.fromString("00000000-5555-0000-0000-0000000000a1");
		UUID eventB = UUID.fromString("00000000-5555-0000-0000-0000000000b1");

		store.enqueue(new ClaimedOutboxEvent(eventA, "Order", aggregateA, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.enqueue(new ClaimedOutboxEvent(eventB, "Order", aggregateB, "order.created", 1, "{}", 0, FIXED_NOW, FIXED_NOW));
		store.throwOnMarkRetry.add(eventA);

		List<UUID> attemptedIds = new ArrayList<>();
		OutboxEventSender sender = message -> {
			attemptedIds.add(message.eventId());
			if (message.eventId().equals(eventA)) {
				throw new IllegalStateException("Kafka failure");
			}
		};

		OutboxPoller poller = new OutboxPoller(
				store,
				sender,
				OutboxRetryPolicy.from(PROPERTIES),
				PROPERTIES,
				FIXED_CLOCK
		);

		OutboxPoller.PollResult result = poller.pollOnce();

		assertThat(result).isEqualTo(new OutboxPoller.PollResult(2, 1, 0, 0, 0));
		assertThat(attemptedIds).containsExactly(eventA, eventB);
		assertThat(store.publishedAtById).containsEntry(eventB, FIXED_NOW);
	}

	@Test
	@SuppressWarnings("unchecked")
	void kafkaSenderPopulatesKeyRawValueAndRequiredHeadersAndEnforcesSendTimeout() {
		KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(any(ProducerRecord.class)))
				.thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

		KafkaOutboxEventSender sender = new KafkaOutboxEventSender(kafkaTemplate, Duration.ofMillis(200));
		UUID eventId = UUID.fromString("12345678-1234-1234-1234-123456789abc");
		UUID aggregateId = UUID.fromString("87654321-4321-4321-4321-cba987654321");
		String rawJson = "{\"raw\":true,\"totalAmount\":\"10.0000\"}";

		sender.send(new OutboxMessage(eventId, "order.events", aggregateId, "order.created", 1, rawJson));

		ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
		verify(kafkaTemplate).send(captor.capture());

		ProducerRecord<String, String> record = captor.getValue();
		assertThat(record.topic()).isEqualTo("order.events");
		assertThat(record.key()).isEqualTo(aggregateId.toString());
		assertThat(record.value()).isEqualTo(rawJson);
		assertThat(new String(record.headers().lastHeader("event-id").value(), StandardCharsets.UTF_8))
				.isEqualTo(eventId.toString());
		assertThat(new String(record.headers().lastHeader("event-type").value(), StandardCharsets.UTF_8))
				.isEqualTo("order.created");
		assertThat(new String(record.headers().lastHeader("schema-version").value(), StandardCharsets.UTF_8))
				.isEqualTo("1");

		KafkaTemplate<String, String> hangingTemplate = mock(KafkaTemplate.class);
		when(hangingTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());
		KafkaOutboxEventSender timingOutSender = new KafkaOutboxEventSender(hangingTemplate, Duration.ofMillis(50));

		assertThatThrownBy(() -> timingOutSender.send(
				new OutboxMessage(eventId, "order.events", aggregateId, "order.created", 1, rawJson)
		))
				.isInstanceOf(OutboxPublishException.class)
				.hasCauseInstanceOf(TimeoutException.class);
	}

	@Test
	@SuppressWarnings("unchecked")
	void kafkaSenderWrapsSynchronousRuntimeExceptionsAndRestoresInterruptFlagOnKafkaInterruptException() {
		UUID eventId = UUID.fromString("12345678-1234-1234-1234-123456789abc");
		UUID aggregateId = UUID.fromString("87654321-4321-4321-4321-cba987654321");
		OutboxMessage message = new OutboxMessage(eventId, "order.events", aggregateId, "order.created", 1, "{}");

		KafkaTemplate<String, String> failingTemplate = mock(KafkaTemplate.class);
		org.apache.kafka.common.errors.TimeoutException kafkaTimeout =
				new org.apache.kafka.common.errors.TimeoutException("Metadata fetch timed out");
		when(failingTemplate.send(any(ProducerRecord.class))).thenThrow(kafkaTimeout);

		KafkaOutboxEventSender failingSender = new KafkaOutboxEventSender(failingTemplate, Duration.ofMillis(200));
		assertThatThrownBy(() -> failingSender.send(message))
				.isInstanceOf(OutboxPublishException.class)
				.hasCause(kafkaTimeout);

		KafkaTemplate<String, String> interruptedTemplate = mock(KafkaTemplate.class);
		InterruptException interruptException = new InterruptException("Producer interrupted");
		when(interruptedTemplate.send(any(ProducerRecord.class))).thenThrow(interruptException);

		KafkaOutboxEventSender interruptedSender = new KafkaOutboxEventSender(interruptedTemplate, Duration.ofMillis(200));
		try {
			assertThatThrownBy(() -> interruptedSender.send(message))
					.isInstanceOf(OutboxPublishException.class)
					.hasCause(interruptException);
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally {
			Thread.interrupted();
		}
	}

	private static final class MutableTestClock extends Clock {

		private final AtomicReference<Instant> current;

		private MutableTestClock(Instant initial) {
			this.current = new AtomicReference<>(initial);
		}

		void setInstant(Instant instant) {
			this.current.set(instant);
		}

		@Override
		public ZoneId getZone() {
			return ZoneOffset.UTC;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return this;
		}

		@Override
		public Instant instant() {
			return current.get();
		}

	}

	private static final class FakeOutboxStore implements OutboxStore {

		private final List<ClaimedOutboxEvent> queue = new ArrayList<>();
		private final Map<UUID, Instant> publishedAtById = new HashMap<>();
		private final Map<UUID, RetryRecord> retriesById = new HashMap<>();
		private final Map<UUID, FailedRecord> failedById = new HashMap<>();
		private final Map<UUID, DeferRecord> deferredById = new HashMap<>();
		private final Set<UUID> throwOnMarkPublished = new HashSet<>();
		private final Set<UUID> throwOnMarkRetry = new HashSet<>();
		private final Set<UUID> fencedMarkRetryIds = new HashSet<>();
		private Instant lastLeaseUntil;

		void enqueue(ClaimedOutboxEvent event) {
			queue.add(event);
		}

		@Override
		public List<ClaimedOutboxEvent> claimNextBatch(int batchSize, Instant now, Instant leaseUntil) {
			this.lastLeaseUntil = leaseUntil;
			List<ClaimedOutboxEvent> claimed = List.copyOf(queue.subList(0, Math.min(batchSize, queue.size())));
			queue.subList(0, claimed.size()).clear();
			return claimed;
		}

		@Override
		public boolean markPublished(UUID id, Instant publishedAt) {
			if (throwOnMarkPublished.contains(id)) {
				throw new IllegalStateException("Simulated DB failure on markPublished");
			}
			publishedAtById.put(id, publishedAt);
			return true;
		}

		@Override
		public boolean markRetry(
				UUID id,
				Instant claimedUntil,
				int newRetryCount,
				Instant nextAttemptAt,
				String lastError
		) {
			if (throwOnMarkRetry.contains(id)) {
				throw new IllegalStateException("Simulated DB failure on markRetry");
			}
			if (fencedMarkRetryIds.contains(id)) {
				return false;
			}
			retriesById.put(id, new RetryRecord(claimedUntil, newRetryCount, nextAttemptAt, lastError));
			return true;
		}

		@Override
		public boolean markFailed(UUID id, Instant claimedUntil, int newRetryCount, String lastError) {
			failedById.put(id, new FailedRecord(claimedUntil, newRetryCount, lastError));
			return true;
		}

		@Override
		public boolean deferAfterAggregateFailure(UUID id, Instant claimedUntil, Instant deferredUntil) {
			deferredById.put(id, new DeferRecord(claimedUntil, deferredUntil));
			return true;
		}

		private record RetryRecord(
				Instant claimedUntil,
				int newRetryCount,
				Instant nextAttemptAt,
				String lastError
		) {
		}

		private record FailedRecord(
				Instant claimedUntil,
				int newRetryCount,
				String lastError
		) {
		}

		private record DeferRecord(
				Instant claimedUntil,
				Instant deferredUntil
		) {
		}

	}

}
