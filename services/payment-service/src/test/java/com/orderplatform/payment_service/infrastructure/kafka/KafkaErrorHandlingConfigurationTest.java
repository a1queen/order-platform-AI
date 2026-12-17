package com.orderplatform.payment_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.backoff.BackOffExecution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaErrorHandlingConfigurationTest {

	@Test
	void resolvesDltDestinationToConfiguredLowercaseTopicPreservingPartition() {
		ConsumerRecord<String, String> recordOnPartition2 = new ConsumerRecord<>("order.events", 2, 10L, "k", "v");
		TopicPartition resolved = KafkaErrorHandlingConfiguration.resolveDltDestination(
				"order.events.dlt",
				recordOnPartition2
		);

		assertThat(resolved).isEqualTo(new TopicPartition("order.events.dlt", 2));
	}

	@Test
	void resolvesUnknownNegativePartitionToDefaultPartitionFallback() {
		ConsumerRecord<String, String> recordWithUnknownPartition =
				new ConsumerRecord<>("order.events", -1, 0L, "k", "v");

		TopicPartition resolved = KafkaErrorHandlingConfiguration.resolveDltDestination(
				"order.events.dlt",
				recordWithUnknownPartition
		);

		assertThat(resolved).isEqualTo(new TopicPartition("order.events.dlt", -1));
	}

	@Test
	void configuresBoundedExponentialBackOffWithExactRetryIntervals() {
		KafkaErrorHandlingProperties.Retry retry = new KafkaErrorHandlingProperties.Retry(
				2,
				Duration.ofMillis(1000),
				2.0,
				Duration.ofMillis(2000)
		);

		ExponentialBackOffWithMaxRetries backOff = KafkaErrorHandlingConfiguration.createRetryBackOff(retry);
		BackOffExecution execution = backOff.start();

		assertThat(execution.nextBackOff()).isEqualTo(1000L);
		assertThat(execution.nextBackOff()).isEqualTo(2000L);
		assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP);
	}

	@Test
	void rejectsInvalidKafkaErrorHandlingProperties() {
		Duration validShutdown = Duration.ofSeconds(25);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties(" ", 3, (short) 1, validShutdown, null))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties(" order.events.dlt", 3, (short) 1, validShutdown, null))
				.isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties("order.events.dlt", 2, (short) 1, validShutdown, null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("dlt-topic-partitions");
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties("order.events.dlt", 3, (short) 0, validShutdown, null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("dlt-topic-replicas");
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties("order.events.dlt", 3, (short) 1, null, null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("shutdown-timeout");
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties("order.events.dlt", 3, (short) 1, Duration.ZERO, null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("shutdown-timeout");
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties("order.events.dlt", 3, (short) 1, Duration.ofMillis(-1), null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("shutdown-timeout");
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties.Retry(
				-1, Duration.ofMillis(100), 2.0, Duration.ofMillis(200)
		)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties.Retry(
				2, Duration.ZERO, 2.0, Duration.ofMillis(200)
		)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties.Retry(
				2, Duration.ofMillis(200), 0.5, Duration.ofMillis(400)
		)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> new KafkaErrorHandlingProperties.Retry(
				2, Duration.ofMillis(500), 2.0, Duration.ofMillis(200)
		)).isInstanceOf(IllegalArgumentException.class);
	}

	@Test
	void configuresHardenedDeadLetterRecovererFlags() {
		DeadLetterPublishingRecoverer recoverer = newRecoverer(mockTemplate());

		assertThat((Boolean) ReflectionTestUtils.getField(recoverer, "failIfSendResultIsError")).isTrue();
		assertThat((Boolean) ReflectionTestUtils.getField(recoverer, "logRecoveryRecord")).isFalse();
		Object recordManager = ReflectionTestUtils.getField(recoverer, "deadLetterRecordManager");
		assertThat((Boolean) ReflectionTestUtils.getField(recordManager, "retainExceptionHeader")).isFalse();
	}

	@Test
	void failsRecoveryWhenDltSendFails() {
		KafkaTemplate<Object, Object> template = mockTemplate();
		when(template.send(any(ProducerRecord.class)))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));
		DeadLetterPublishingRecoverer recoverer = newRecoverer(template);

		assertThatThrownBy(() -> recoverer.accept(
				new ConsumerRecord<>("order.events", 0, 1L, (Object) "k", (Object) "v"),
				null,
				new IllegalStateException("boom")
		)).isInstanceOf(KafkaException.class);
	}

	@Test
	void doesNotLogRawRecordContentWhenPublishingToDlt() {
		KafkaTemplate<Object, Object> template = mockTemplate();
		DeadLetterPublishingRecoverer recoverer = newRecoverer(template);
		Logger logger = (Logger) LoggerFactory.getLogger(recoverer.getClass());
		Level originalLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.TRACE);
		try {
			recoverer.accept(
					new ConsumerRecord<>("order.events", 0, 1L, (Object) "SENTINEL_KEY", (Object) "SENTINEL_VALUE"),
					null,
					new IllegalStateException("boom")
			);

			assertThat(appender.list).filteredOn(event -> event.getLevel() == Level.INFO).isEmpty();
			assertThat(appender.list).noneMatch(event -> event.getFormattedMessage().contains("SENTINEL_"));
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(originalLevel);
		}
	}

	@Test
	void excludesRawExceptionTextHeadersWhileRetainingFqcnAndOriginalHeaders() {
		KafkaTemplate<Object, Object> template = mockTemplate();
		DeadLetterPublishingRecoverer recoverer = newRecoverer(template);
		ConsumerRecord<Object, Object> record = new ConsumerRecord<>("order.events", 1, 7L, (Object) "k", (Object) "v");
		for (String spoofed : KafkaErrorHandlingConfiguration.RAW_EXCEPTION_HEADERS) {
			record.headers().add(spoofed, "SPOOFED".getBytes(StandardCharsets.UTF_8));
		}

		recoverer.accept(record, null, new ListenerExecutionFailedException(
				"wrapper", new IllegalStateException(
						"SENSITIVE_OUTER_TEXT", new InboundEventContractException("SENSITIVE_CAUSE_TEXT"))));

		ProducerRecord<Object, Object> sent = captureSent(template);
		assertThat(sent.topic()).isEqualTo("order.events.dlt");
		assertThat(sent.partition()).isEqualTo(1);
		assertNoRawExceptionHeaders(sent);
		assertThat(sent.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC)).isNotNull();
		assertThat(sent.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION)).isNotNull();
		assertThat(sent.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET)).isNotNull();
		assertThat(headerText(sent, KafkaHeaders.DLT_EXCEPTION_FQCN)).isEqualTo(ListenerExecutionFailedException.class.getName());
		assertThat(headerText(sent, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN))
				.isEqualTo(IllegalStateException.class.getName());
		for (Header header : sent.headers()) {
			assertThat(new String(header.value(), StandardCharsets.ISO_8859_1)).doesNotContain("SENSITIVE_");
		}
	}

	@Test
	void excludesRawExceptionTextHeadersForValueAndKeyPoisonPills() {
		for (boolean isKey : new boolean[] {false, true}) {
			KafkaTemplate<Object, Object> template = mockTemplate();
			DeadLetterPublishingRecoverer recoverer = newRecoverer(template);
			ConsumerRecord<Object, Object> record =
					new ConsumerRecord<>("order.events", 0, 3L, (Object) null, (Object) null);
			SerializationUtils.deserializationException(
					record.headers(), new byte[] {1, 2}, new SerializationException("RAW_POISON_TEXT"), isKey);

			recoverer.accept(record, null, new IllegalStateException("wrapper"));

			ProducerRecord<Object, Object> sent = captureSent(template);
			assertNoRawExceptionHeaders(sent);
			String fqcnHeader = isKey ? KafkaHeaders.DLT_KEY_EXCEPTION_FQCN : KafkaHeaders.DLT_EXCEPTION_FQCN;
			assertThat(sent.headers().lastHeader(fqcnHeader)).isNotNull();
			for (Header header : sent.headers()) {
				assertThat(new String(header.value(), StandardCharsets.ISO_8859_1)).doesNotContain("RAW_POISON_TEXT");
			}
		}
	}

	@Test
	void classifiesSerializationExceptionAsNotRetryableWhileRetryingTransientFailures() {
		DeadLetterPublishingRecoverer recoverer = mock(DeadLetterPublishingRecoverer.class);
		KafkaErrorHandlingProperties properties = new KafkaErrorHandlingProperties(
				"order.events.dlt", 3, (short) 1, Duration.ofSeconds(25),
				new KafkaErrorHandlingProperties.Retry(2, Duration.ofMillis(1), 2.0, Duration.ofMillis(2))
		);
		DefaultErrorHandler handler = new KafkaErrorHandlingConfiguration().kafkaErrorHandler(recoverer, properties);
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		ConsumerRecord<Object, Object> record = new ConsumerRecord<>("order.events", 0, 1L, (Object) "k", (Object) "v");

		assertThat(handler.handleOne(new SerializationException("bad"), record, consumer, container)).isTrue();
		assertThat(handler.handleOne(
				new ListenerExecutionFailedException("wrapped", new SerializationException("bad")),
				record, consumer, container)).isTrue();
		verify(recoverer, times(2)).accept(eq(record), any(), any(Exception.class));

		DeadLetterPublishingRecoverer untouched = mock(DeadLetterPublishingRecoverer.class);
		DefaultErrorHandler transientHandler =
				new KafkaErrorHandlingConfiguration().kafkaErrorHandler(untouched, properties);
		boolean recovered = transientHandler.handleOne(
				new TransientPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "temporary timeout"),
				record, consumer, container);
		assertThat(recovered).isFalse();
		verify(untouched, never()).accept(any(ConsumerRecord.class), any(), any(Exception.class));
	}

	@SuppressWarnings("unchecked")
	private static KafkaTemplate<Object, Object> mockTemplate() {
		KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
		when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
		return template;
	}

	private static DeadLetterPublishingRecoverer newRecoverer(KafkaTemplate<Object, Object> template) {
		KafkaErrorHandlingProperties properties =
				new KafkaErrorHandlingProperties("order.events.dlt", 3, (short) 1, Duration.ofSeconds(25), null);
		return new KafkaErrorHandlingConfiguration().deadLetterPublishingRecoverer(template, properties);
	}

	@SuppressWarnings("unchecked")
	private static ProducerRecord<Object, Object> captureSent(KafkaTemplate<Object, Object> template) {
		ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
		verify(template).send(captor.capture());
		return captor.getValue();
	}

	private static void assertNoRawExceptionHeaders(ProducerRecord<Object, Object> sent) {
		for (String rawHeader : KafkaErrorHandlingConfiguration.RAW_EXCEPTION_HEADERS) {
			assertThat(sent.headers().headers(rawHeader)).as(rawHeader).isEmpty();
		}
	}

	private static String headerText(ProducerRecord<Object, Object> sent, String name) {
		return new String(sent.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
	}

}
