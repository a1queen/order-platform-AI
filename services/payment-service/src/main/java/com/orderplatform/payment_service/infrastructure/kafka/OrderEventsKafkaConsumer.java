package com.orderplatform.payment_service.infrastructure.kafka;

import java.util.Objects;
import java.util.Optional;

import com.orderplatform.payment_service.application.port.in.PaymentProcessingOutcome;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentUseCase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Inbound Kafka adapter consuming {@code order.events}, validating {@code order.created} ({@code v1}) contracts,
 * and delegating idempotent payment processing to {@link ProcessOrderCreatedPaymentUseCase}.
 * <p>
 * Intentionally NOT annotated with {@code @Transactional}: external payment provider calls must execute strictly
 * outside any open database transaction.
 */
@Component
@ConditionalOnProperty(
		prefix = "payment.kafka.consumer",
		name = "enabled",
		havingValue = "true",
		matchIfMissing = true
)
public class OrderEventsKafkaConsumer {

	public static final String LISTENER_ID = "paymentOrderEventsListener";
	public static final String MDC_ORDER_ID = "orderId";
	public static final String MDC_EVENT_ID = "eventId";

	private static final Logger log = LoggerFactory.getLogger(OrderEventsKafkaConsumer.class);

	private final OrderCreatedEventV1ContractValidator contractValidator;
	private final ProcessOrderCreatedPaymentUseCase processOrderCreatedPaymentUseCase;

	public OrderEventsKafkaConsumer(
			OrderCreatedEventV1ContractValidator contractValidator,
			ProcessOrderCreatedPaymentUseCase processOrderCreatedPaymentUseCase
	) {
		this.contractValidator = Objects.requireNonNull(contractValidator, "contractValidator must not be null");
		this.processOrderCreatedPaymentUseCase = Objects.requireNonNull(
				processOrderCreatedPaymentUseCase,
				"processOrderCreatedPaymentUseCase must not be null"
		);
	}

	@KafkaListener(
			id = LISTENER_ID,
			idIsGroup = false,
			groupId = "${spring.kafka.consumer.group-id}",
			topics = "${payment.kafka.order-events-topic:order.events}",
			concurrency = "${spring.kafka.listener.concurrency:1}"
	)
	public void onOrderEvent(ConsumerRecord<String, String> record) {
		Objects.requireNonNull(record, "record must not be null");

		Optional<ProcessOrderCreatedPaymentCommand> maybeCommand = contractValidator.validateAndMap(
				record.key(),
				record.headers(),
				record.value()
		);
		if (maybeCommand.isEmpty()) {
			log.debug(
					"Skipping unrelated event type on topic={} partition={} offset={}",
					record.topic(),
					record.partition(),
					record.offset()
			);
			return;
		}

		ProcessOrderCreatedPaymentCommand command = maybeCommand.orElseThrow();
		String previousOrderId = MDC.get(MDC_ORDER_ID);
		String previousEventId = MDC.get(MDC_EVENT_ID);
		MDC.put(MDC_ORDER_ID, command.orderId().toString());
		MDC.put(MDC_EVENT_ID, command.eventId().toString());
		try {
			PaymentProcessingOutcome outcome = processOrderCreatedPaymentUseCase.process(command);

			switch (outcome) {
				case PaymentProcessingOutcome.Settled settled -> log.info(
						"Settled payment id={} orderId={} eventId={} provider={} status={}",
						settled.payment().id(),
						settled.payment().orderId(),
						command.eventId(),
						settled.payment().provider().code(),
						settled.payment().status()
				);
				case PaymentProcessingOutcome.SkippedDuplicateEvent skipped -> log.debug(
						"Skipped duplicate eventId={} orderId={} on topic={} partition={} offset={}",
						skipped.eventId(),
						skipped.orderId(),
						record.topic(),
						record.partition(),
						record.offset()
				);
				case PaymentProcessingOutcome.SkippedAlreadySettledOrder skipped -> log.info(
						"Recorded deduplication marker for already-settled orderId={} eventId={}",
						skipped.orderId(),
						skipped.eventId()
				);
			}
		}
		finally {
			restoreMdcKey(MDC_ORDER_ID, previousOrderId);
			restoreMdcKey(MDC_EVENT_ID, previousEventId);
		}
	}

	private static void restoreMdcKey(String key, String previousValue) {
		if (previousValue != null) {
			MDC.put(key, previousValue);
		}
		else {
			MDC.remove(key);
		}
	}

}
