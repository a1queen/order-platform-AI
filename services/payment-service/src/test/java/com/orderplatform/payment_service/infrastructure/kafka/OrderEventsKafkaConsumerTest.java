package com.orderplatform.payment_service.infrastructure.kafka;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.orderplatform.payment_service.application.port.in.PaymentProcessingOutcome;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentUseCase;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;
import com.orderplatform.payment_service.domain.UnsupportedCurrencyException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderEventsKafkaConsumerTest {

	private static final UUID EVENT_ID = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final Instant OCCURRED_AT = Instant.parse("2026-05-01T12:34:56.123456Z");
	private static final String SAMPLE_JSON = "{\"sample\":true}";

	@Mock
	private OrderCreatedEventV1ContractValidator contractValidator;

	@Mock
	private ProcessOrderCreatedPaymentUseCase processOrderCreatedPaymentUseCase;

	private OrderEventsKafkaConsumer consumer;

	@BeforeEach
	void setUp() {
		consumer = new OrderEventsKafkaConsumer(contractValidator, processOrderCreatedPaymentUseCase);
	}

	@Test
	void delegatesValidatedCommandAndHandlesAllProcessingOutcomes() {
		ProcessOrderCreatedPaymentCommand command = ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("21.4999"),
				"EUR",
				OCCURRED_AT
		);
		ConsumerRecord<String, String> record = recordWithHeaders(ORDER_ID.toString(), SAMPLE_JSON, "order.created");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenReturn(Optional.of(command));

		Payment settledPayment = Payment.succeeded(
				UUID.randomUUID(),
				ORDER_ID,
				Money.of(new BigDecimal("21.4999"), "EUR"),
				new PaymentChargeResult(PaymentProvider.of("STRIPE_CARD"), "sim-stripe-ref"),
				OCCURRED_AT
		);
		when(processOrderCreatedPaymentUseCase.process(command))
				.thenReturn(new PaymentProcessingOutcome.Settled(settledPayment))
				.thenReturn(new PaymentProcessingOutcome.SkippedDuplicateEvent(EVENT_ID, ORDER_ID))
				.thenReturn(new PaymentProcessingOutcome.SkippedAlreadySettledOrder(EVENT_ID, ORDER_ID));

		consumer.onOrderEvent(record);
		consumer.onOrderEvent(record);
		consumer.onOrderEvent(record);

		verify(processOrderCreatedPaymentUseCase, org.mockito.Mockito.times(3)).process(command);
	}

	@Test
	void skipsUnknownEventTypeWithoutInvokingUseCase() {
		ConsumerRecord<String, String> record = recordWithHeaders(ORDER_ID.toString(), null, "order.cancelled");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenReturn(Optional.empty());

		consumer.onOrderEvent(record);

		verifyNoInteractions(processOrderCreatedPaymentUseCase);
	}

	@Test
	void propagatesContractValidationExceptionsWithoutInvokingUseCase() {
		ConsumerRecord<String, String> record = recordWithHeaders(ORDER_ID.toString(), "{bad", "order.created");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenThrow(new InboundEventContractException("Malformed JSON"));

		assertThatThrownBy(() -> consumer.onOrderEvent(record))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("Malformed JSON");

		verifyNoInteractions(processOrderCreatedPaymentUseCase);
	}

	@Test
	void propagatesTransientAndUnsupportedCurrencyExceptionsFromUseCase() {
		ProcessOrderCreatedPaymentCommand command = ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("21.0053"),
				"EUR",
				OCCURRED_AT
		);
		ConsumerRecord<String, String> record = recordWithHeaders(ORDER_ID.toString(), SAMPLE_JSON, "order.created");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenReturn(Optional.of(command));

		when(processOrderCreatedPaymentUseCase.process(command))
				.thenThrow(
						new TransientPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "Provider timeout"),
						new UnsupportedCurrencyException("GBP")
				);

		assertThatThrownBy(() -> consumer.onOrderEvent(record))
				.isInstanceOf(TransientPaymentProviderException.class)
				.hasMessageContaining("Provider timeout");

		assertThatThrownBy(() -> consumer.onOrderEvent(record))
				.isInstanceOf(UnsupportedCurrencyException.class)
				.hasMessageContaining("GBP");
	}

	@Test
	void populatesMdcDuringUseCaseExecutionAndRestoresOnlyOwnKeysWithoutClearingTraceContext() {
		ProcessOrderCreatedPaymentCommand command = ProcessOrderCreatedPaymentCommand.of(
				EVENT_ID,
				ORDER_ID,
				new BigDecimal("21.4999"),
				"EUR",
				OCCURRED_AT
		);
		ConsumerRecord<String, String> record = recordWithHeaders(ORDER_ID.toString(), SAMPLE_JSON, "order.created");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenReturn(Optional.of(command));

		MDC.put("traceId", "trace-abc-123");
		try {
			when(processOrderCreatedPaymentUseCase.process(command)).thenAnswer(invocation -> {
				assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_ORDER_ID)).isEqualTo(ORDER_ID.toString());
				assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_EVENT_ID)).isEqualTo(EVENT_ID.toString());
				assertThat(MDC.get("traceId")).isEqualTo("trace-abc-123");
				return new PaymentProcessingOutcome.SkippedDuplicateEvent(EVENT_ID, ORDER_ID);
			});

			consumer.onOrderEvent(record);

			assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_ORDER_ID)).isNull();
			assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_EVENT_ID)).isNull();
			assertThat(MDC.get("traceId")).isEqualTo("trace-abc-123");

			// Also verify MDC keys are cleaned up when use case throws an exception
			doThrow(new TransientPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "Timeout"))
					.when(processOrderCreatedPaymentUseCase)
					.process(command);

			assertThatThrownBy(() -> consumer.onOrderEvent(record))
					.isInstanceOf(TransientPaymentProviderException.class);

			assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_ORDER_ID)).isNull();
			assertThat(MDC.get(OrderEventsKafkaConsumer.MDC_EVENT_ID)).isNull();
			assertThat(MDC.get("traceId")).isEqualTo("trace-abc-123");
		}
		finally {
			MDC.remove("traceId");
		}
	}

	@Test
	void registersConsumerBeanByDefaultAndWhenEnabledAndOmitsWhenDisabled() {
		ApplicationContextRunner contextRunner = new ApplicationContextRunner()
				.withUserConfiguration(OrderEventsKafkaConsumer.class)
				.withBean(
						OrderCreatedEventV1ContractValidator.class,
						() -> mock(OrderCreatedEventV1ContractValidator.class)
				)
				.withBean(
						ProcessOrderCreatedPaymentUseCase.class,
						() -> mock(ProcessOrderCreatedPaymentUseCase.class)
				);

		contextRunner.run(context -> assertThat(context).hasSingleBean(OrderEventsKafkaConsumer.class));

		contextRunner
				.withPropertyValues("payment.kafka.consumer.enabled=true")
				.run(context -> assertThat(context).hasSingleBean(OrderEventsKafkaConsumer.class));

		contextRunner
				.withPropertyValues("payment.kafka.consumer.enabled=false")
				.run(context -> assertThat(context).doesNotHaveBean(OrderEventsKafkaConsumer.class));
	}

	@Test
	void skipsUnknownEventTypeWithoutLoggingRawRecordKey() {
		String sentinelKey = "untrusted-key-sentinel-98765";
		ConsumerRecord<String, String> record = recordWithHeaders(sentinelKey, null, "order.cancelled");
		when(contractValidator.validateAndMap(record.key(), record.headers(), record.value()))
				.thenReturn(Optional.empty());

		Logger logger = (Logger) LoggerFactory.getLogger(OrderEventsKafkaConsumer.class);
		Level previousLevel = logger.getLevel();
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		logger.addAppender(appender);
		logger.setLevel(Level.DEBUG);
		try {
			consumer.onOrderEvent(record);

			verifyNoInteractions(processOrderCreatedPaymentUseCase);
			assertThat(appender.list).hasSize(1);
			ILoggingEvent event = appender.list.get(0);
			assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
			assertThat(event.getFormattedMessage())
					.contains("topic=order.events", "partition=0", "offset=42")
					.doesNotContain(sentinelKey, "key=");
		}
		finally {
			logger.detachAppender(appender);
			appender.stop();
			logger.setLevel(previousLevel);
		}
	}

	private static ConsumerRecord<String, String> recordWithHeaders(String key, String value, String eventType) {
		RecordHeaders headers = new RecordHeaders();
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
		return new ConsumerRecord<>(
				"order.events",
				0,
				42L,
				0L,
				TimestampType.CREATE_TIME,
				ConsumerRecord.NULL_SIZE,
				ConsumerRecord.NULL_SIZE,
				key,
				value,
				headers,
				Optional.empty()
		);
	}

}
