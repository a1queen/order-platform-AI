package com.orderplatform.payment_service.infrastructure.kafka;

import java.time.Duration;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOffExecution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

}
