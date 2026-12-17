package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

public class OutboxPollerScheduler implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(OutboxPollerScheduler.class);
	private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(180);
	private static final int LIFECYCLE_PHASE = Integer.MAX_VALUE - 100;

	private final OutboxPoller outboxPoller;
	private final Duration pollInterval;
	private final AtomicBoolean running = new AtomicBoolean();
	private volatile ScheduledExecutorService executor;

	public OutboxPollerScheduler(OutboxPoller outboxPoller, Duration pollInterval) {
		this.outboxPoller = Objects.requireNonNull(outboxPoller, "outboxPoller must not be null");
		this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval must not be null");
		if (pollInterval.isZero() || pollInterval.isNegative() || pollInterval.toMillis() < 1) {
			throw new IllegalArgumentException("pollInterval must be at least 1 ms");
		}
	}

	@Override
	public synchronized void start() {
		if (!running.compareAndSet(false, true)) {
			return;
		}
		executor = Executors.newSingleThreadScheduledExecutor(task -> {
			Thread thread = new Thread(task, "payment-outbox-poller");
			thread.setDaemon(false);
			return thread;
		});
		executor.scheduleWithFixedDelay(
				this::pollSafely,
				0,
				pollInterval.toMillis(),
				TimeUnit.MILLISECONDS
		);
	}

	@Override
	public void stop() {
		stop(() -> { });
	}

	@Override
	public synchronized void stop(Runnable callback) {
		Objects.requireNonNull(callback, "callback must not be null");
		running.set(false);
		ScheduledExecutorService currentExecutor = executor;
		if (currentExecutor == null) {
			callback.run();
			return;
		}
		currentExecutor.shutdown();
		awaitTermination(currentExecutor);
		executor = null;
		callback.run();
	}

	@Override
	public boolean isRunning() {
		return running.get();
	}

	@Override
	public boolean isAutoStartup() {
		return true;
	}

	@Override
	public int getPhase() {
		return LIFECYCLE_PHASE;
	}

	private void pollSafely() {
		if (!running.get()) {
			return;
		}
		try {
			outboxPoller.pollOnce();
		}
		catch (RuntimeException ex) {
			log.error(
					"Outbox polling cycle failed (failureCode=POLL_FAILED, exceptionType={})",
					ex.getClass().getSimpleName(),
					ex
			);
		}
	}

	private static void awaitTermination(ScheduledExecutorService executor) {
		long deadline = System.nanoTime() + SHUTDOWN_TIMEOUT.toNanos();
		boolean interrupted = false;
		while (!executor.isTerminated()) {
			long remaining = deadline - System.nanoTime();
			if (remaining <= 0) {
				log.error("Outbox polling shutdown timed out (failureCode=SHUTDOWN_TIMEOUT)");
				break;
			}
			try {
				if (executor.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
					break;
				}
			}
			catch (InterruptedException ignored) {
				interrupted = true;
			}
		}
		if (interrupted) {
			Thread.currentThread().interrupt();
		}
	}

}