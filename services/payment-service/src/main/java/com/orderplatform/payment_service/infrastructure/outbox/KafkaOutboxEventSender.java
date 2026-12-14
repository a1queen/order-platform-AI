package com.orderplatform.payment_service.infrastructure.outbox;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;

public class KafkaOutboxEventSender implements OutboxEventSender {

	public static final String HEADER_EVENT_ID = "event-id";
	public static final String HEADER_EVENT_TYPE = "event-type";
	public static final String HEADER_SCHEMA_VERSION = "schema-version";

	private final KafkaTemplate<Object, Object> kafkaTemplate;
	private final Duration sendTimeout;

	public KafkaOutboxEventSender(KafkaTemplate<Object, Object> kafkaTemplate, Duration sendTimeout) {
		this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
		this.sendTimeout = Objects.requireNonNull(sendTimeout, "sendTimeout must not be null");
		if (sendTimeout.compareTo(Duration.ofMillis(1)) < 0) {
			throw new IllegalArgumentException("sendTimeout must be at least 1 ms");
		}
	}

	@Override
	public void send(OutboxMessage message) {
		Objects.requireNonNull(message, "message must not be null");
		ProducerRecord<Object, Object> record = new ProducerRecord<>(
				message.topic(),
				null,
				message.aggregateId().toString(),
				message.payload()
		);
		record.headers().add(new RecordHeader(HEADER_EVENT_ID, utf8(message.eventId().toString())));
		record.headers().add(new RecordHeader(HEADER_EVENT_TYPE, utf8(message.eventType())));
		record.headers().add(new RecordHeader(
				HEADER_SCHEMA_VERSION,
				utf8(Integer.toString(message.schemaVersion()))
		));

		try {
			kafkaTemplate.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new OutboxPublishException(OutboxPublishException.Code.INTERRUPTED);
		}
		catch (InterruptException ex) {
			Thread.currentThread().interrupt();
			throw new OutboxPublishException(OutboxPublishException.Code.INTERRUPTED);
		}
		catch (TimeoutException ex) {
			throw new OutboxPublishException(OutboxPublishException.Code.ACK_TIMEOUT);
		}
		catch (ExecutionException ex) {
			if (ex.getCause() instanceof InterruptException) {
				Thread.currentThread().interrupt();
				throw new OutboxPublishException(OutboxPublishException.Code.INTERRUPTED);
			}
			throw new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED);
		}
		catch (RuntimeException ex) {
			if (ex instanceof OutboxPublishException publishException) {
				throw publishException;
			}
			throw new OutboxPublishException(OutboxPublishException.Code.SEND_FAILED);
		}
	}

	private static byte[] utf8(String value) {
		return value.getBytes(StandardCharsets.UTF_8);
	}

}