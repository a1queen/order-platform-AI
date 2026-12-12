package com.orderplatform.order_service.infrastructure.outbox;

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

	private static final Duration MIN_SEND_TIMEOUT = Duration.ofMillis(1);

	private final KafkaTemplate<String, String> kafkaTemplate;
	private final Duration sendTimeout;

	public KafkaOutboxEventSender(KafkaTemplate<String, String> kafkaTemplate, Duration sendTimeout) {
		this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
		this.sendTimeout = Objects.requireNonNull(sendTimeout, "sendTimeout must not be null");
		if (sendTimeout.compareTo(MIN_SEND_TIMEOUT) < 0) {
			throw new IllegalArgumentException("sendTimeout must be at least 1 ms");
		}
	}

	@Override
	public void send(OutboxMessage message) {
		Objects.requireNonNull(message, "message must not be null");

		ProducerRecord<String, String> record = new ProducerRecord<>(
				message.topic(),
				null,
				message.aggregateId().toString(),
				message.payload()
		);
		record.headers().add(new RecordHeader(
				HEADER_EVENT_ID,
				message.eventId().toString().getBytes(StandardCharsets.UTF_8)
		));
		record.headers().add(new RecordHeader(
				HEADER_EVENT_TYPE,
				message.eventType().getBytes(StandardCharsets.UTF_8)
		));
		record.headers().add(new RecordHeader(
				HEADER_SCHEMA_VERSION,
				Integer.toString(message.schemaVersion()).getBytes(StandardCharsets.UTF_8)
		));

		try {
			kafkaTemplate.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
		}
		catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new OutboxPublishException("Interrupted while waiting for Kafka broker acknowledgment", ex);
		}
		catch (InterruptException ex) {
			Thread.currentThread().interrupt();
			throw new OutboxPublishException("Interrupted while sending event " + message.eventId() + " to Kafka", ex);
		}
		catch (ExecutionException ex) {
			Throwable cause = (ex.getCause() != null) ? ex.getCause() : ex;
			throw new OutboxPublishException("Kafka broker rejected or failed to publish event " + message.eventId(), cause);
		}
		catch (TimeoutException ex) {
			throw new OutboxPublishException(
					"Timed out after " + sendTimeout.toMillis() + " ms waiting for Kafka acknowledgment",
					ex
			);
		}
		catch (RuntimeException ex) {
			if (ex instanceof OutboxPublishException publishException) {
				throw publishException;
			}
			throw new OutboxPublishException("Failed to send event " + message.eventId() + " to Kafka", ex);
		}
	}

}
