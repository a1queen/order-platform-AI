package com.orderplatform.order_service.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import com.orderplatform.order_service.application.port.out.OrderExpirationPort;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderExpirationWorkerTest {

	private static final Instant NOW = Instant.parse("2026-05-01T12:00:00.123456Z");

	@Test
	void expiresWithTtlCutoffAndConfiguredBatchSize() {
		AtomicReference<ExpirationRequest> request = new AtomicReference<>();
		OrderExpirationPort port = (cutoff, now, batchSize) -> {
			request.set(new ExpirationRequest(cutoff, now, batchSize));
			return 7;
		};
		OrderExpirationWorker worker = new OrderExpirationWorker(
				port,
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ofMinutes(5),
				12,
				true
		);

		assertThat(worker.expireOnce()).isEqualTo(7);
		assertThat(request.get()).isEqualTo(new ExpirationRequest(NOW.minus(Duration.ofMinutes(5)), NOW, 12));
	}

	@Test
	void disabledWorkerDoesNotInvokeExpirationPort() {
		OrderExpirationWorker worker = new OrderExpirationWorker(
				(cutoff, now, batchSize) -> {
					throw new AssertionError("Expiration port must not be called when disabled");
				},
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ofMinutes(5),
				12,
				false
		);

		assertThat(worker.expireOnce()).isZero();
	}

	@Test
	void rejectsInvalidTtlAndBatchSize() {
		assertThatThrownBy(() -> new OrderExpirationWorker(
				(cutoff, now, batchSize) -> 0,
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ZERO,
				1,
				true
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("ttl");

		assertThatThrownBy(() -> new OrderExpirationWorker(
				(cutoff, now, batchSize) -> 0,
				Clock.fixed(NOW, ZoneOffset.UTC),
				Duration.ofSeconds(1),
				0,
				true
		))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("batchSize");
	}

	private record ExpirationRequest(Instant cutoff, Instant now, int batchSize) {
	}

}