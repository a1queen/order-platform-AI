package com.orderplatform.payment_service.infrastructure.outbox;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class OutboxPollerSchedulerTest {

	@Test
	void shutdownStopsFuturePolls() throws Exception {
		OutboxPoller poller = mock(OutboxPoller.class);
		AtomicInteger polls = new AtomicInteger();
		CountDownLatch firstPoll = new CountDownLatch(1);
		doAnswer(invocation -> {
			polls.incrementAndGet();
			firstPoll.countDown();
			return null;
		}).when(poller).pollOnce();
		OutboxPollerScheduler scheduler = new OutboxPollerScheduler(poller, Duration.ofMillis(10));

		try {
			scheduler.start();
			assertThat(firstPoll.await(2, TimeUnit.SECONDS)).isTrue();
			scheduler.stop();
			int stoppedAt = polls.get();
			Thread.sleep(50);
			assertThat(polls.get()).isEqualTo(stoppedAt);
			assertThat(scheduler.isRunning()).isFalse();
			assertThat(scheduler.getPhase()).isGreaterThan(0);
		}
		finally {
			scheduler.stop();
		}
	}

	@Test
	void shutdownWaitsForActiveBatchWithoutInterruptingIt() throws Exception {
		OutboxPoller poller = mock(OutboxPoller.class);
		CountDownLatch batchStarted = new CountDownLatch(1);
		CountDownLatch releaseBatch = new CountDownLatch(1);
		CountDownLatch stopCallback = new CountDownLatch(1);
		AtomicBoolean interruptedDuringBatch = new AtomicBoolean();
		doAnswer(invocation -> {
			batchStarted.countDown();
			try {
				releaseBatch.await();
			}
			catch (InterruptedException failure) {
				interruptedDuringBatch.set(true);
				Thread.currentThread().interrupt();
			}
			return null;
		}).when(poller).pollOnce();
		OutboxPollerScheduler scheduler = new OutboxPollerScheduler(poller, Duration.ofMillis(10));
		ExecutorService stopper = Executors.newSingleThreadExecutor();
		try {
			scheduler.start();
			assertThat(batchStarted.await(2, TimeUnit.SECONDS)).isTrue();
			Future<?> stopFuture = stopper.submit(() -> scheduler.stop(stopCallback::countDown));
			assertThat(stopCallback.await(100, TimeUnit.MILLISECONDS)).isFalse();
			releaseBatch.countDown();
			assertThat(stopCallback.await(2, TimeUnit.SECONDS)).isTrue();
			stopFuture.get(2, TimeUnit.SECONDS);
			assertThat(interruptedDuringBatch).isFalse();
			assertThat(scheduler.isRunning()).isFalse();
			verify(poller).pollOnce();
		}
		finally {
			releaseBatch.countDown();
			scheduler.stop();
			stopper.shutdownNow();
		}
	}

	@Test
	void logsRuntimeExceptionFromPollCycleWithExceptionMetadataAndContinuesPolling() throws Exception {
		OutboxPoller poller = mock(OutboxPoller.class);
		AtomicInteger calls = new AtomicInteger();
		CountDownLatch secondPoll = new CountDownLatch(1);
		doAnswer(invocation -> {
			if (calls.incrementAndGet() == 1) {
				throw new IllegalStateException("database unavailable");
			}
			secondPoll.countDown();
			return null;
		}).when(poller).pollOnce();
		OutboxPollerScheduler scheduler = new OutboxPollerScheduler(poller, Duration.ofMillis(10));

		Logger logger = (Logger) LoggerFactory.getLogger(OutboxPollerScheduler.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.WARN);
		try {
			scheduler.start();
			assertThat(secondPoll.await(2, TimeUnit.SECONDS)).isTrue();
			scheduler.stop();

			assertThat(calls.get()).isGreaterThanOrEqualTo(2);
			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.getFirst();
			assertThat(event.getLevel()).isEqualTo(Level.ERROR);
			assertThat(event.getFormattedMessage())
					.contains("Outbox polling cycle failed", "failureCode=POLL_FAILED", "exceptionType=IllegalStateException");
			assertThat(event.getThrowableProxy()).isNotNull();
			assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
			assertThat(event.getThrowableProxy().getMessage()).isEqualTo("database unavailable");
		}
		finally {
			scheduler.stop();
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

}