package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import static org.assertj.core.api.Assertions.assertThat;

final class PaymentOutcomeKafkaTestSupport {

	static final String SOURCE_TOPIC = "payment.events";
	static final String DLT_TOPIC = "payment.events.dlt";
	static final String DEFAULT_EVENT_ID = "10000000-0000-4000-8000-000000000001";
	static final String DEFAULT_ORDER_ID = "99999999-8888-7777-6666-555555555555";
	static final String DEFAULT_PAYMENT_ID = "20000000-0000-4000-8000-000000000001";
	static final String DEFAULT_OCCURRED_AT = "2026-05-01T12:35:01.654321Z";
	static final String DEFAULT_CURRENCY = "PLN";
	static final String DEFAULT_PROVIDER = "BLIK";
	static final String DEFAULT_SCHEMA_VERSION = PaymentOutcomeEventV1Validator.SCHEMA_VERSION_HEADER;

	private static final Object TOPIC_CREATION_LOCK = new Object();

	private PaymentOutcomeKafkaTestSupport() {
	}

	static void ensureTopicWithPartitions(
			String bootstrapServers,
			String topic,
			int expectedPartitions
	) throws Exception {
		ensureTopicsWithPartitions(bootstrapServers, expectedPartitions, topic);
	}

	static void ensureTopicsWithPartitions(
			String bootstrapServers,
			int expectedPartitions,
			String... topics
	) throws Exception {
		Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
		if (expectedPartitions <= 0) {
			throw new IllegalArgumentException("expectedPartitions must be positive");
		}
		Objects.requireNonNull(topics, "topics must not be null");
		if (topics.length == 0) {
			throw new IllegalArgumentException("topics must not be empty");
		}
		for (String topic : topics) {
			if (topic == null || topic.isBlank()) {
				throw new IllegalArgumentException("topic must not be null or blank");
			}
		}

		synchronized (TOPIC_CREATION_LOCK) {
			try (AdminClient adminClient = AdminClient.create(Map.of(
					AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers
			))) {
				Set<String> existingTopics = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);
				for (String topic : topics) {
					if (!existingTopics.contains(topic)) {
						try {
							adminClient.createTopics(List.of(new NewTopic(topic, expectedPartitions, (short) 1)))
									.all().get(10, TimeUnit.SECONDS);
						}
						catch (ExecutionException ex) {
							if (!(ex.getCause() instanceof TopicExistsException)) {
								throw ex;
							}
						}
					}
					awaitTopicPartitions(adminClient, topic, expectedPartitions);
				}
			}
		}
	}

	private static void awaitTopicPartitions(
			AdminClient adminClient,
			String topic,
			int expectedPartitions
	) throws Exception {
		long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
		while (System.nanoTime() < deadline) {
			try {
				TopicDescription description = adminClient.describeTopics(List.of(topic))
						.allTopicNames().get(2, TimeUnit.SECONDS).get(topic);
				if (description != null) {
					assertThat(description.partitions())
							.as("partitions for %s", topic)
							.hasSize(expectedPartitions);
					return;
				}
			}
			catch (ExecutionException ex) {
				if (!(ex.getCause() instanceof UnknownTopicOrPartitionException)) {
					throw ex;
				}
			}
			Thread.sleep(100);
		}
		throw new AssertionError("Topic metadata did not become available for " + topic);
	}

	static ConsumerRecord<byte[], byte[]> awaitDltRecord(
			String bootstrapServers,
			String dltTopic,
			int partition,
			String groupPrefix,
			String eventId,
			Duration timeout
	) {
		Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
		Objects.requireNonNull(dltTopic, "dltTopic must not be null");
		Objects.requireNonNull(groupPrefix, "groupPrefix must not be null");
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(timeout, "timeout must not be null");
		if (partition < 0) {
			throw new IllegalArgumentException("partition must not be negative");
		}
		if (timeout.isZero() || timeout.isNegative()) {
			throw new IllegalArgumentException("timeout must be positive");
		}

		Properties consumerProperties = new Properties();
		consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, groupPrefix + UUID.randomUUID());
		consumerProperties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
		consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(
				consumerProperties, new ByteArrayDeserializer(), new ByteArrayDeserializer()
		)) {
			TopicPartition dltPartition = new TopicPartition(dltTopic, partition);
			consumer.assign(List.of(dltPartition));
			consumer.seekToBeginning(List.of(dltPartition));
			long deadline = System.nanoTime() + timeout.toNanos();
			long maxPollNanos = Duration.ofMillis(250).toNanos();
			long remainingNanos;
			while ((remainingNanos = deadline - System.nanoTime()) > 0) {
				Duration pollTimeout = Duration.ofNanos(Math.min(maxPollNanos, remainingNanos));
				for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTimeout)) {
					Header header = record.headers().lastHeader(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID);
					if (header != null
							&& header.value() != null
							&& eventId.equals(new String(header.value(), StandardCharsets.UTF_8))) {
						return record;
					}
				}
			}
		}
		throw new AssertionError("Expected DLT record not found for event " + eventId);
	}

	static RecordMetadata sendRawBytes(
			String bootstrapServers,
			String topic,
			int partition,
			byte[] key,
			byte[] value,
			Iterable<Header> headers
	) throws Exception {
		Objects.requireNonNull(bootstrapServers, "bootstrapServers must not be null");
		Objects.requireNonNull(topic, "topic must not be null");
		if (partition < 0) {
			throw new IllegalArgumentException("partition must not be negative");
		}

		Properties producerProperties = new Properties();
		producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
		try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
				producerProperties, new ByteArraySerializer(), new ByteArraySerializer()
		)) {
			ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, partition, key, value, headers);
			return producer.send(record).get(10, TimeUnit.SECONDS);
		}
	}

	static <T extends Headers> T addRequiredHeaders(T headers, String eventId, String eventType) {
		return addRequiredHeaders(headers, eventId, eventType, DEFAULT_SCHEMA_VERSION);
	}

	static <T extends Headers> T addRequiredHeaders(
			T headers,
			String eventId,
			String eventType,
			String schemaVersion
	) {
		Objects.requireNonNull(headers, "headers must not be null");
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(eventType, "eventType must not be null");
		Objects.requireNonNull(schemaVersion, "schemaVersion must not be null");
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, utf8(eventId));
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, utf8(eventType));
		headers.add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, utf8(schemaVersion));
		return headers;
	}

	static byte[] utf8(String value) {
		return Objects.requireNonNull(value, "value must not be null").getBytes(StandardCharsets.UTF_8);
	}

	/**
	 * Builds a payment outcome v1 JSON envelope using default test metadata
	 * ({@link #DEFAULT_OCCURRED_AT}, {@link #DEFAULT_CURRENCY}, {@link #DEFAULT_PROVIDER}).
	 * <p>
	 * {@code outcomeFields} must be a valid JSON field fragment ending with a trailing comma
	 * (for example {@code "\"providerReference\": \"provider-reference\","}) because it is
	 * interpolated directly before {@code "status"}.
	 */
	static String paymentOutcomePayload(
			String eventId,
			String orderId,
			String paymentId,
			String eventType,
			String status,
			String amount,
			String outcomeFields
	) {
		return paymentOutcomePayload(
				eventId,
				orderId,
				paymentId,
				eventType,
				status,
				DEFAULT_OCCURRED_AT,
				amount,
				DEFAULT_CURRENCY,
				DEFAULT_PROVIDER,
				outcomeFields
		);
	}

	/**
	 * Builds a payment outcome v1 JSON envelope with explicit event metadata.
	 * <p>
	 * {@code outcomeFields} must be a valid JSON field fragment ending with a trailing comma
	 * because it is interpolated directly before {@code "status"}.
	 */
	static String paymentOutcomePayload(
			String eventId,
			String orderId,
			String paymentId,
			String eventType,
			String status,
			String occurredAt,
			String amount,
			String currency,
			String provider,
			String outcomeFields
	) {
		Objects.requireNonNull(eventId, "eventId must not be null");
		Objects.requireNonNull(orderId, "orderId must not be null");
		Objects.requireNonNull(paymentId, "paymentId must not be null");
		Objects.requireNonNull(eventType, "eventType must not be null");
		Objects.requireNonNull(status, "status must not be null");
		Objects.requireNonNull(occurredAt, "occurredAt must not be null");
		Objects.requireNonNull(amount, "amount must not be null");
		Objects.requireNonNull(currency, "currency must not be null");
		Objects.requireNonNull(provider, "provider must not be null");
		Objects.requireNonNull(outcomeFields, "outcomeFields must not be null");

		return """
				{
				  "eventId": "%s",
				  "eventType": "%s",
				  "schemaVersion": 1,
				  "occurredAt": "%s",
				  "aggregateId": "%s",
				  "payload": {
				    "paymentId": "%s",
				    "orderId": "%s",
				    "amount": "%s",
				    "currency": "%s",
				    "provider": "%s",
				    %s
				    "status": "%s"
				  }
				}
				""".formatted(
				eventId,
				eventType,
				occurredAt,
				orderId,
				paymentId,
				orderId,
				amount,
				currency,
				provider,
				outcomeFields,
				status
		);
	}

}
