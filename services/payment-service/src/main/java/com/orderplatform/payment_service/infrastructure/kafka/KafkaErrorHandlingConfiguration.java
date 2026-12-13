package com.orderplatform.payment_service.infrastructure.kafka;

import java.util.HashMap;
import java.util.Map;

import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import com.orderplatform.payment_service.domain.PermanentPaymentException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;

/**
 * Configures Spring Kafka error handling, bounded exponential-backoff retries, and dead-letter publishing
 * to {@code order.events.dlt}.
 * <p>
 * The producer factory uses {@link DelegatingByTypeSerializer} supporting both {@link String} and raw {@code byte[]}
 * keys/values so {@link DeadLetterPublishingRecoverer} can safely publish both normal failed records and
 * {@link DeserializationException} poison-pill payloads.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(KafkaErrorHandlingProperties.class)
public class KafkaErrorHandlingConfiguration {

	@Bean
	@SuppressWarnings("removal")
	ProducerFactory<Object, Object> kafkaProducerFactory(
			KafkaProperties kafkaProperties,
			ObjectProvider<KafkaConnectionDetails> connectionDetailsProvider
	) {
		Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties());
		connectionDetailsProvider.ifAvailable(details -> {
			props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, details.getProducer().getBootstrapServers());
			if (details.getProducer().getSecurityProtocol() != null) {
				props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, details.getProducer().getSecurityProtocol());
			}
		});
		props.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
		props.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);

		DelegatingByTypeSerializer keySerializer = createStringOrBytesSerializer();
		DelegatingByTypeSerializer valueSerializer = createStringOrBytesSerializer();
		return new DefaultKafkaProducerFactory<>(props, keySerializer, valueSerializer);
	}

	@Bean
	KafkaTemplate<Object, Object> kafkaTemplate(ProducerFactory<Object, Object> kafkaProducerFactory) {
		return new KafkaTemplate<>(kafkaProducerFactory);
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
