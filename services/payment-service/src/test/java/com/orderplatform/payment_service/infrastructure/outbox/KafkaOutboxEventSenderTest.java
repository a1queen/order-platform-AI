package com.orderplatform.payment_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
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

class KafkaOutboxEventSenderTest {

	private static final String EVENT_ID = "11111111-1111-1111-1111-111111111111";
	private static final String ORDER_ID = "22222222-2222-2222-2222-222222222222";
	private static final String PAYLOAD = "{\"eventId\":\"" + EVENT_ID + "\",\"amount\":\"987.6543\"}";

	@Test
	void sendsExactTopicKeyPayloadAndSingleUtf8Headers() {
		KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
		CompletableFuture<SendResult<Object, Object>> acknowledged = CompletableFuture.completedFuture(null);
		when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(acknowledged);
		KafkaOutboxEventSender sender = new KafkaOutboxEventSender(kafkaTemplate, Duration.ofSeconds(5));

		sender.send(new OutboxMessage(
				"payment.events",
				UUID.fromString(EVENT_ID),
				UUID.fromString(ORDER_ID),
				"payment.succeeded",
				1,
				PAYLOAD
		));

		ArgumentCaptor<ProducerRecord<Object, Object>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
		verify(kafkaTemplate).send(recordCaptor.capture());
		ProducerRecord<Object, Object> record = recordCaptor.getValue();
		assertThat(record.topic()).isEqualTo("payment.events");
		assertThat(record.key()).isEqualTo(ORDER_ID);
		assertThat(record.value()).isEqualTo(PAYLOAD);
		assertHeader(record, KafkaOutboxEventSender.HEADER_EVENT_ID, EVENT_ID);
		assertHeader(record, KafkaOutboxEventSender.HEADER_EVENT_TYPE, "payment.succeeded");
		assertHeader(record, KafkaOutboxEventSender.HEADER_SCHEMA_VERSION, "1");
		assertThat(record.headers().toArray()).hasSize(3);
	}

	@Test
	void mapsAcknowledgementTimeoutToSafeCode() {
		KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
		when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());
		KafkaOutboxEventSender sender = new KafkaOutboxEventSender(kafkaTemplate, Duration.ofMillis(10));

		assertThatThrownBy(() -> sender.send(message()))
				.isInstanceOf(OutboxPublishException.class)
				.satisfies(failure -> {
					OutboxPublishException publishException = (OutboxPublishException) failure;
					assertThat(publishException.code()).isEqualTo(OutboxPublishException.Code.ACK_TIMEOUT);
					assertThat(publishException.getMessage()).isEqualTo("ACK_TIMEOUT");
					assertThat(publishException.getCause()).isNull();
				});
	}

	@Test
	void discardsRawKafkaFailureCause() {
		KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
		CompletableFuture<SendResult<Object, Object>> failed = new CompletableFuture<>();
		failed.completeExceptionally(new IllegalStateException("987.6543 EUR raw-json"));
		when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failed);
		KafkaOutboxEventSender sender = new KafkaOutboxEventSender(kafkaTemplate, Duration.ofSeconds(1));

		assertThatThrownBy(() -> sender.send(message()))
				.isInstanceOf(OutboxPublishException.class)
				.satisfies(failure -> {
					OutboxPublishException publishException = (OutboxPublishException) failure;
					assertThat(publishException.code()).isEqualTo(OutboxPublishException.Code.SEND_FAILED);
					assertThat(publishException.getMessage()).doesNotContain("987.6543", "EUR", "raw-json");
					assertThat(publishException.getCause()).isNull();
				});
	}

	@Test
	void restoresInterruptFlagWhenAcknowledgementWaitIsInterrupted() {
		KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
		CompletableFuture<SendResult<Object, Object>> interrupted = new CompletableFuture<>() {
			@Override
			public SendResult<Object, Object> get(long timeout, TimeUnit unit)
					throws InterruptedException, ExecutionException, TimeoutException {
				throw new InterruptedException("raw interruption detail");
			}
		};
		when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(interrupted);
		KafkaOutboxEventSender sender = new KafkaOutboxEventSender(kafkaTemplate, Duration.ofSeconds(1));

		try {
			assertThatThrownBy(() -> sender.send(message()))
					.isInstanceOf(OutboxPublishException.class)
					.satisfies(failure -> {
						OutboxPublishException publishException = (OutboxPublishException) failure;
						assertThat(publishException.code()).isEqualTo(OutboxPublishException.Code.INTERRUPTED);
						assertThat(publishException.getCause()).isNull();
					});
			assertThat(Thread.currentThread().isInterrupted()).isTrue();
		}
		finally {
			Thread.interrupted();
		}
	}

	private static void assertHeader(ProducerRecord<Object, Object> record, String name, String expected) {
		assertThat(record.headers().headers(name)).hasSize(1);
		assertThat(record.headers().lastHeader(name).value())
				.isEqualTo(expected.getBytes(StandardCharsets.UTF_8));
	}

	private static OutboxMessage message() {
		return new OutboxMessage(
				"payment.events",
				UUID.fromString(EVENT_ID),
				UUID.fromString(ORDER_ID),
				"payment.succeeded",
				1,
				PAYLOAD
		);
	}

}