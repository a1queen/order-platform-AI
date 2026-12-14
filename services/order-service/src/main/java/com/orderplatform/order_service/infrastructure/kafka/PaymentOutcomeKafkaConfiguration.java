package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.regex.Pattern;

import com.orderplatform.order_service.application.InvalidOrderStateTransitionException;
import com.orderplatform.order_service.application.OrderNotFoundForPaymentEventException;
import com.orderplatform.order_service.application.OrderPaymentMismatchException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(PaymentOutcomeKafkaProperties.class)
public class PaymentOutcomeKafkaConfiguration {

	public static final String DLT_ERROR_CODE_HEADER = "payment-event-error-code";

	private static final Pattern CANONICAL_EVENT_ID_PATTERN = Pattern.compile(
			"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
	);

	@Bean
	DefaultKafkaProducerFactoryCustomizer dltProducerFactoryCustomizer() {
		return PaymentOutcomeKafkaConfiguration::configureDelegatingSerializers;
	}

	@SuppressWarnings("unchecked")
	private static void configureDelegatingSerializers(DefaultKafkaProducerFactory<?, ?> producerFactory) {
		DefaultKafkaProducerFactory<Object, Object> typedFactory =
				(DefaultKafkaProducerFactory<Object, Object>) producerFactory;
		typedFactory.setKeySerializerSupplier(PaymentOutcomeKafkaConfiguration::createStringOrBytesSerializer);
		typedFactory.setValueSerializerSupplier(PaymentOutcomeKafkaConfiguration::createStringOrBytesSerializer);
	}

	@Bean
	ContainerCustomizer<Object, Object, ConcurrentMessageListenerContainer<Object, Object>>
			listenerShutdownTimeoutCustomizer(PaymentOutcomeKafkaProperties properties) {
		long shutdownTimeoutMillis = properties.shutdownTimeout().toMillis();
		return container -> container.getContainerProperties().setShutdownTimeout(shutdownTimeoutMillis);
	}

	@Bean
	@ConditionalOnProperty(
			prefix = "order.kafka.payment-outcome-consumer",
			name = "enabled",
			havingValue = "true"
	)
	org.apache.kafka.clients.admin.NewTopic paymentEventsDltTopic(PaymentOutcomeKafkaProperties properties) {
		return TopicBuilder.name(properties.dltTopic())
				.partitions(properties.dltTopicPartitions())
				.replicas(properties.dltTopicReplicas())
				.build();
	}

	@Bean
	DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
			KafkaTemplate<Object, Object> kafkaTemplate,
			PaymentOutcomeKafkaProperties properties
	) {
		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
				kafkaTemplate,
				(record, exception) -> resolveDltDestination(properties.dltTopic(), record)
		) {
			@Override
			protected ProducerRecord<Object, Object> createProducerRecord(
					ConsumerRecord<?, ?> record,
					TopicPartition topicPartition,
					Headers headers,
					byte[] key,
					byte[] value
			) {
				Headers safeHeaders = createSafeDltHeaders(record.headers(), safeFailureCodeFromHeaders(headers));
				return super.createProducerRecord(record, topicPartition, safeHeaders, key, value);
			}
		};
		recoverer.setExceptionHeadersCreator(PaymentOutcomeKafkaConfiguration::addSafeErrorCodeHeader);
		recoverer.setFailIfSendResultIsError(true);
		recoverer.setLogRecoveryRecord(false);
		recoverer.setRetainExceptionHeader(false);
		return recoverer;
	}

	@Bean
	DefaultErrorHandler kafkaErrorHandler(
			DeadLetterPublishingRecoverer recoverer,
			PaymentOutcomeKafkaProperties properties
	) {
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, createRetryBackOff(properties.retry()));
		errorHandler.setCommitRecovered(true);
		errorHandler.addNotRetryableExceptions(
				InboundPaymentEventContractException.class,
				DeserializationException.class,
				org.apache.kafka.common.errors.SerializationException.class,
				DataIntegrityViolationException.class,
				OrderNotFoundForPaymentEventException.class,
				OrderPaymentMismatchException.class,
				InvalidOrderStateTransitionException.class,
				PaymentOutcomeProcessingException.NonRetryable.class
		);
		return errorHandler;
	}

	static TopicPartition resolveDltDestination(String dltTopic, ConsumerRecord<?, ?> record) {
		int partition = record != null && record.partition() >= 0 ? record.partition() : -1;
		return new TopicPartition(dltTopic, partition);
	}

	static ExponentialBackOffWithMaxRetries createRetryBackOff(PaymentOutcomeKafkaProperties.Retry retry) {
		ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
		backOff.setInitialInterval(retry.initialInterval().toMillis());
		backOff.setMultiplier(retry.multiplier());
		backOff.setMaxInterval(retry.maxInterval().toMillis());
		return backOff;
	}

	static DelegatingByTypeSerializer createStringOrBytesSerializer() {
		return new DelegatingByTypeSerializer(Map.of(
				String.class, new StringSerializer(),
				byte[].class, new ByteArraySerializer()
		));
	}

	static String safeFailureCode(Throwable exception) {
		Throwable current = exception;
		for (int depth = 0; current != null && depth < 16; depth++, current = current.getCause()) {
			if (current instanceof InboundPaymentEventContractException contractException) {
				return contractException.errorCode();
			}
			if (current instanceof PaymentOutcomeProcessingException processingException) {
				return processingException.errorCode();
			}
			if (current instanceof DeserializationException
					|| current instanceof org.apache.kafka.common.errors.SerializationException) {
				return "DESERIALIZATION_FAILURE";
			}
			if (current instanceof DataIntegrityViolationException) {
				return "DATA_INTEGRITY_VIOLATION";
			}
			if (current instanceof OrderNotFoundForPaymentEventException) {
				return "ORDER_NOT_FOUND";
			}
			if (current instanceof OrderPaymentMismatchException) {
				return "ORDER_PAYMENT_MISMATCH";
			}
			if (current instanceof InvalidOrderStateTransitionException) {
				return "INVALID_ORDER_STATE_TRANSITION";
			}
		}
		return "PAYMENT_EVENT_PROCESSING_FAILURE";
	}

	private static void addSafeErrorCodeHeader(
			Headers kafkaHeaders,
			Exception exception,
			boolean isKey,
			DeadLetterPublishingRecoverer.HeaderNames headerNames
	) {
		kafkaHeaders.remove(DLT_ERROR_CODE_HEADER);
		kafkaHeaders.add(new RecordHeader(
				DLT_ERROR_CODE_HEADER,
				safeFailureCode(exception).getBytes(StandardCharsets.UTF_8)
		));
	}

	private static String safeFailureCodeFromHeaders(Headers headers) {
		Header header = headers.lastHeader(DLT_ERROR_CODE_HEADER);
		if (header == null || header.value() == null) {
			return "PAYMENT_EVENT_PROCESSING_FAILURE";
		}
		try {
			String errorCode = StandardCharsets.UTF_8.newDecoder()
					.onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(ByteBuffer.wrap(header.value()))
					.toString();
			return errorCode.matches("[A-Z][A-Z0-9_-]{0,63}")
					? errorCode
					: "PAYMENT_EVENT_PROCESSING_FAILURE";
		}
		catch (CharacterCodingException ex) {
			return "PAYMENT_EVENT_PROCESSING_FAILURE";
		}
	}

	private static Headers createSafeDltHeaders(Headers originalHeaders, String safeFailureCode) {
		Headers safeHeaders = new RecordHeaders();
		String eventId = strictHeaderValue(originalHeaders, PaymentOutcomeEventV1Validator.HEADER_EVENT_ID);
		String eventType = strictHeaderValue(originalHeaders, PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE);
		String schemaVersion = strictHeaderValue(originalHeaders, PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION);
		if (eventId != null && CANONICAL_EVENT_ID_PATTERN.matcher(eventId).matches()
				&& (PaymentOutcomeEventV1Validator.EVENT_TYPE_PAYMENT_SUCCEEDED.equals(eventType)
						|| PaymentOutcomeEventV1Validator.EVENT_TYPE_PAYMENT_FAILED.equals(eventType))
				&& PaymentOutcomeEventV1Validator.SCHEMA_VERSION_HEADER.equals(schemaVersion)) {
			safeHeaders.add(new RecordHeader(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8)));
			safeHeaders.add(new RecordHeader(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8)));
			safeHeaders.add(new RecordHeader(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, schemaVersion.getBytes(StandardCharsets.UTF_8)));
		}
		safeHeaders.add(new RecordHeader(DLT_ERROR_CODE_HEADER, safeFailureCode.getBytes(StandardCharsets.UTF_8)));
		return safeHeaders;
	}

	private static String strictHeaderValue(Headers headers, String headerName) {
		if (headers == null) {
			return null;
		}
		Header found = null;
		int count = 0;
		for (Header header : headers.headers(headerName)) {
			found = header;
			count++;
		}
		if (count != 1 || found == null || found.value() == null) {
			return null;
		}
		try {
			String value = StandardCharsets.UTF_8.newDecoder()
					.onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(ByteBuffer.wrap(found.value()))
					.toString();
			return value.isBlank() || !value.equals(value.strip()) ? null : value;
		}
		catch (CharacterCodingException ex) {
			return null;
		}
	}

}