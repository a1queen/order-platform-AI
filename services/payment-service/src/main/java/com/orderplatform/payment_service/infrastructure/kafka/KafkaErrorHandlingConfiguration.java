package com.orderplatform.payment_service.infrastructure.kafka;

import java.util.List;
import java.util.Map;

import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PermanentPaymentException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;

/**
 * Configures Spring Kafka error handling, bounded exponential-backoff retries, listener graceful shutdown timeout,
 * and dead-letter publishing to {@code order.events.dlt}.
 * <p>
 * Customizes Spring Boot's auto-configured {@code DefaultKafkaProducerFactory} with {@link DelegatingByTypeSerializer}
 * supporting both {@link String} and raw {@code byte[]} keys/values (while preserving Boot's native
 * {@code KafkaConnectionDetails} and {@code SslBundles} support) so {@link DeadLetterPublishingRecoverer} can safely
 * publish both normal failed records and {@link DeserializationException} poison-pill payloads.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(KafkaErrorHandlingProperties.class)
public class KafkaErrorHandlingConfiguration {

	/** Headers that may carry raw exception text or serialized poison-pill exceptions; never forwarded to the DLT. */
	static final List<String> RAW_EXCEPTION_HEADERS = List.of(
			KafkaHeaders.DLT_EXCEPTION_MESSAGE,
			KafkaHeaders.DLT_EXCEPTION_STACKTRACE,
			KafkaHeaders.DLT_KEY_EXCEPTION_MESSAGE,
			KafkaHeaders.DLT_KEY_EXCEPTION_STACKTRACE,
			SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER,
			SerializationUtils.KEY_DESERIALIZER_EXCEPTION_HEADER
	);

	@Bean
	DefaultKafkaProducerFactoryCustomizer dltProducerFactoryCustomizer() {
		return this::configureDelegatingSerializers;
	}

	@SuppressWarnings("unchecked")
	private void configureDelegatingSerializers(
			org.springframework.kafka.core.DefaultKafkaProducerFactory<?, ?> producerFactory
	) {
		var typedFactory = (org.springframework.kafka.core.DefaultKafkaProducerFactory<Object, Object>) producerFactory;
		typedFactory.setKeySerializerSupplier(KafkaErrorHandlingConfiguration::createStringOrBytesSerializer);
		typedFactory.setValueSerializerSupplier(KafkaErrorHandlingConfiguration::createStringOrBytesSerializer);
	}

	@Bean
	ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
			listenerShutdownTimeoutCustomizer(KafkaErrorHandlingProperties properties) {
		long shutdownTimeoutMillis = properties.shutdownTimeout().toMillis();
		return container -> container.getContainerProperties().setShutdownTimeout(shutdownTimeoutMillis);
	}

	@Bean
	@ConditionalOnProperty(
			prefix = "payment.kafka.consumer",
			name = "enabled",
			havingValue = "true",
			matchIfMissing = true
	)
	NewTopic orderEventsDltTopic(KafkaErrorHandlingProperties properties) {
		return TopicBuilder.name(properties.dltTopic())
				.partitions(properties.dltTopicPartitions())
				.replicas(properties.dltTopicReplicas())
				.build();
	}

	@Bean
	DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
			KafkaTemplate<Object, Object> kafkaTemplate,
			KafkaErrorHandlingProperties properties
	) {
		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
				kafkaTemplate,
				(record, ex) -> resolveDltDestination(properties.dltTopic(), record)
		) {
			@Override
			protected ProducerRecord<Object, Object> createProducerRecord(
					ConsumerRecord<?, ?> record,
					TopicPartition topicPartition,
					Headers headers,
					byte[] key,
					byte[] value
			) {
				if (headers != null) {
					for (String rawHeader : RAW_EXCEPTION_HEADERS) {
						headers.remove(rawHeader);
					}
				}
				return super.createProducerRecord(record, topicPartition, headers, key, value);
			}
		};
		// excludeHeader() drops the headers Spring Kafka adds itself; createProducerRecord() above additionally drops
		// spoofed or inherited copies already present on the inbound record (defence in depth).
		recoverer.setFailIfSendResultIsError(true);
		recoverer.setLogRecoveryRecord(false);
		recoverer.setRetainExceptionHeader(false);
		recoverer.excludeHeader(
				DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_MSG,
				DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.EX_STACKTRACE
		);
		return recoverer;
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler(
			DeadLetterPublishingRecoverer recoverer,
			KafkaErrorHandlingProperties properties
	) {
		ExponentialBackOffWithMaxRetries backOff = createRetryBackOff(properties.retry());
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
		errorHandler.setCommitRecovered(true);
		errorHandler.addNotRetryableExceptions(
				InboundEventContractException.class,
				PaymentDomainValidationException.class,
				UnsupportedCurrencyException.class,
				PermanentPaymentException.class,
				DeserializationException.class,
				SerializationException.class
		);
		return errorHandler;
	}

	static TopicPartition resolveDltDestination(String dltTopic, ConsumerRecord<?, ?> record) {
		int partition = (record != null && record.partition() >= 0) ? record.partition() : -1;
		return new TopicPartition(dltTopic, partition);
	}

	static ExponentialBackOffWithMaxRetries createRetryBackOff(KafkaErrorHandlingProperties.Retry retry) {
		ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
		backOff.setInitialInterval(retry.initialInterval().toMillis());
		backOff.setMultiplier(retry.multiplier());
		backOff.setMaxInterval(retry.maxInterval().toMillis());
		return backOff;
	}

	private static DelegatingByTypeSerializer createStringOrBytesSerializer() {
		return new DelegatingByTypeSerializer(Map.of(
				String.class, new StringSerializer(),
				byte[].class, new ByteArraySerializer()
		));
	}

}
