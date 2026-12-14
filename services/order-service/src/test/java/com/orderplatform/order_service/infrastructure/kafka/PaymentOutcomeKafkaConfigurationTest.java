package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;

import com.orderplatform.order_service.application.OrderNotFoundForPaymentEventException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOffExecution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentOutcomeKafkaConfigurationTest {

	@Test
	void preservesDltTopicAndSourcePartition() {
		ConsumerRecord<String, String> record = new ConsumerRecord<>("payment.events", 2, 10L, "key", "value");

		assertThat(PaymentOutcomeKafkaConfiguration.resolveDltDestination("payment.events.dlt", record))
				.isEqualTo(new TopicPartition("payment.events.dlt", 2));
	}

	@Test
	void configuresExactlyTwoExponentialRetriesAtOneAndTwoSeconds() {
		PaymentOutcomeKafkaProperties.Retry retry = new PaymentOutcomeKafkaProperties.Retry(
				2, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(2)
		);
		ExponentialBackOffWithMaxRetries backOff = PaymentOutcomeKafkaConfiguration.createRetryBackOff(retry);
		BackOffExecution execution = backOff.start();

		assertThat(execution.nextBackOff()).isEqualTo(1000L);
		assertThat(execution.nextBackOff()).isEqualTo(2000L);
		assertThat(execution.nextBackOff()).isEqualTo(BackOffExecution.STOP);
	}

	@Test
	void delegatesBothStringAndByteArraySerialization() {
		var serializer = PaymentOutcomeKafkaConfiguration.createStringOrBytesSerializer();
		byte[] rawBytes = new byte[] {(byte) 0xff, 0x00};

		assertThat(serializer.serialize("payment.events.dlt", null, "valid-json"))
				.isEqualTo("valid-json".getBytes(StandardCharsets.UTF_8));
		assertThat(serializer.serialize("payment.events.dlt", null, rawBytes)).containsExactly(rawBytes);
	}

	@Test
	void createsOnlySafeFailureCodesAndDropsOriginalExceptionCauses() {
		String code = PaymentOutcomeKafkaConfiguration.safeFailureCode(
				new OrderNotFoundForPaymentEventException(UUID.fromString("99999999-8888-7777-6666-555555555555"))
		);
		PaymentOutcomeProcessingException wrapped = new PaymentOutcomeProcessingException.NonRetryable(code);

		assertThat(code).isEqualTo("ORDER_NOT_FOUND");
		assertThat(wrapped.getMessage()).isEqualTo("Payment outcome processing failed: ORDER_NOT_FOUND");
		assertThat(wrapped.getCause()).isNull();
		assertThat(PaymentOutcomeKafkaConfiguration.safeFailureCode(new RuntimeException("RAW_SECRET")))
				.isEqualTo("PAYMENT_EVENT_PROCESSING_FAILURE");
	}

	@Test
	void validatesDltTopicAndShutdownProperties() {
		assertThatThrownBy(() -> new PaymentOutcomeKafkaProperties(
				"payment.events.dlt", 2, (short) 1, Duration.ofSeconds(25), null
		)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 3");
		assertThatThrownBy(() -> new PaymentOutcomeKafkaProperties(
				"payment.events.dlt", 3, (short) 0, Duration.ofSeconds(25), null
		)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 1");
		assertThatThrownBy(() -> new PaymentOutcomeKafkaProperties(
				"payment.events.dlt", 3, (short) 1, Duration.ZERO, null
		)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("shutdown-timeout");
	}

}