package com.orderplatform.order_service.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import com.orderplatform.order_service.application.port.out.OrderRetentionPort;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderRetentionWorkerTest {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");

	@Test
	void prunesSeparateCutoffsInConfiguredBoundedBatches() {
		AtomicReference<RetentionRequest> outboxRequest = new AtomicReference<>();
		AtomicReference<RetentionRequest> processedEventsRequest = new AtomicReference<>();
		OrderRetentionPort port = new OrderRetentionPort() {
			@Override
			public int deletePublishedOutboxBatch(Instant cutoff, int batchSize) {
				outboxRequest.set(new RetentionRequest(cutoff, batchSize));
				return 2;
			}

			@Override
			public int deleteProcessedEventsBatch(Instant cutoff, int batchSize) {
				processedEventsRequest.set(new RetentionRequest(cutoff, batchSize));
				return 3;
			}
		};
		OrderRetentionWorker worker = new OrderRetentionWorker(
				port,
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ofDays(30),
				Duration.ofDays(8),
				25,
				true
		);

		assertThat(worker.pruneOnce()).isEqualTo(new OrderRetentionWorker.RetentionResult(2, 3));
		assertThat(outboxRequest.get()).isEqualTo(new RetentionRequest(NOW.minus(Duration.ofDays(30)), 25));
		assertThat(processedEventsRequest.get()).isEqualTo(new RetentionRequest(NOW.minus(Duration.ofDays(8)), 25));
	}

	@Test
	void disabledWorkerDoesNotInvokeRetentionPort() {
		OrderRetentionPort port = new OrderRetentionPort() {
			@Override
			public int deletePublishedOutboxBatch(Instant cutoff, int batchSize) {
				throw new AssertionError("Outbox retention port must not be called when disabled");
			}

			@Override
			public int deleteProcessedEventsBatch(Instant cutoff, int batchSize) {
				throw new AssertionError("Processed-event retention port must not be called when disabled");
			}
		};
		OrderRetentionWorker worker = new OrderRetentionWorker(
				port,
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ofDays(30),
				Duration.ofDays(8),
				25,
				false
		);

		assertThat(worker.pruneOnce()).isEqualTo(new OrderRetentionWorker.RetentionResult(0, 0));
	}

	@Test
	void rejectsInvalidTtlsAndBatchSize() {
		OrderRetentionPort port = new OrderRetentionPort() {
			@Override
			public int deletePublishedOutboxBatch(Instant cutoff, int batchSize) {
				return 0;
			}

			@Override
			public int deleteProcessedEventsBatch(Instant cutoff, int batchSize) {
				return 0;
			}
		};

		assertThatThrownBy(() -> new OrderRetentionWorker(
				port, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ZERO, Duration.ofDays(8), 1, true
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("outboxTtl");

		assertThatThrownBy(() -> new OrderRetentionWorker(
				port, Clock.fixed(NOW, ZoneOffset.UTC), Duration.ofDays(30), Duration.ofDays(8), 0, true
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("batchSize");
	}

	private record RetentionRequest(Instant cutoff, int batchSize) {
	}

}