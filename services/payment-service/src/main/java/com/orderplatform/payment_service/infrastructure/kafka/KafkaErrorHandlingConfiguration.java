package com.orderplatform.payment_service.infrastructure.kafka;

import java.util.Map;

import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PermanentPaymentException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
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
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;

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
		return new DeadLetterPublishingRecoverer(
				kafkaTemplate,
				(record, ex) -> resolveDltDestination(properties.dltTopic(), record)
		);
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
				DeserializationException.class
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
