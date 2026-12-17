package com.orderplatform.order_service.infrastructure.kafka;

import java.util.Objects;
import java.util.Optional;

import com.orderplatform.order_service.application.InvalidOrderStateTransitionException;
import com.orderplatform.order_service.application.OrderNotFoundForPaymentEventException;
import com.orderplatform.order_service.application.OrderPaymentMismatchException;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import com.orderplatform.order_service.application.PaymentOutcomeResult;
import com.orderplatform.order_service.application.port.in.PaymentOutcomeHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataIntegrityViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(
		prefix = "order.kafka.payment-outcome-consumer",
		name = "enabled",
		havingValue = "true"
)
public class PaymentOutcomeKafkaConsumer {

	public static final String LISTENER_ID = "orderPaymentEventsListener";
	public static final String MDC_ORDER_ID = "orderId";
	public static final String MDC_EVENT_ID = "eventId";

	private static final Logger log = LoggerFactory.getLogger(PaymentOutcomeKafkaConsumer.class);

	private final PaymentOutcomeEventV1Validator validator;
	private final PaymentOutcomeHandler paymentOutcomeHandler;

	public PaymentOutcomeKafkaConsumer(
			PaymentOutcomeEventV1Validator validator,
			PaymentOutcomeHandler paymentOutcomeHandler
	) {
		this.validator = Objects.requireNonNull(validator, "validator must not be null");
		this.paymentOutcomeHandler = Objects.requireNonNull(paymentOutcomeHandler, "paymentOutcomeHandler must not be null");
	}

	@KafkaListener(
			id = LISTENER_ID,
			idIsGroup = false,
			groupId = "${spring.kafka.consumer.group-id}",
			topics = "${order.kafka.payment-events-topic:payment.events}"
	)
	public void onPaymentOutcome(ConsumerRecord<String, String> record) {
		Objects.requireNonNull(record, "record must not be null");

		Optional<PaymentOutcomeCommand> maybeCommand = validator.validateAndMap(
				record.key(),
				record.headers(),
				record.value()
		);
		if (maybeCommand.isEmpty()) {
			log.debug(
					"Skipped unsupported payment event topic={} partition={} offset={}",
					record.topic(),
					record.partition(),
					record.offset()
			);
			return;
		}

		PaymentOutcomeCommand command = maybeCommand.orElseThrow();
		String previousOrderId = MDC.get(MDC_ORDER_ID);
		String previousEventId = MDC.get(MDC_EVENT_ID);
		try {
			MDC.put(MDC_ORDER_ID, command.orderId().toString());
			MDC.put(MDC_EVENT_ID, command.eventId().toString());
			PaymentOutcomeResult result = handleWithSanitizedErrors(command);
			logResult(record, command, result);
		}
		finally {
			restoreMdcKey(MDC_ORDER_ID, previousOrderId);
			restoreMdcKey(MDC_EVENT_ID, previousEventId);
		}
	}

	private PaymentOutcomeResult handleWithSanitizedErrors(PaymentOutcomeCommand command) {
		try {
			return paymentOutcomeHandler.handle(command);
		}
		catch (PaymentOutcomeProcessingException ex) {
			throw ex;
		}
		catch (OrderNotFoundForPaymentEventException ex) {
			throw new PaymentOutcomeProcessingException.NonRetryable("ORDER_NOT_FOUND");
		}
		catch (OrderPaymentMismatchException ex) {
			throw new PaymentOutcomeProcessingException.NonRetryable("ORDER_PAYMENT_MISMATCH");
		}
		catch (InvalidOrderStateTransitionException ex) {
			throw new PaymentOutcomeProcessingException.NonRetryable("INVALID_ORDER_STATE_TRANSITION");
		}
		catch (DataIntegrityViolationException ex) {
			throw new PaymentOutcomeProcessingException.NonRetryable("DATA_INTEGRITY_VIOLATION");
		}
		catch (RuntimeException ex) {
			throw new PaymentOutcomeProcessingException("PAYMENT_OUTCOME_HANDLER_FAILURE");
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

	private static void logResult(
			ConsumerRecord<String, String> record,
			PaymentOutcomeCommand command,
			PaymentOutcomeResult result
	) {
		switch (result) {
			case PaymentOutcomeResult.Applied applied -> log.info(
					"Payment event handled topic={} partition={} offset={} key={} eventId={} orderId={} handlingOutcome=Applied paymentOutcome={}",
					record.topic(), record.partition(), record.offset(), record.key(), command.eventId(), command.orderId(),
					applied.outcome()
			);
			case PaymentOutcomeResult.SkippedDuplicateEvent ignored -> log.debug(
					"Payment event handled topic={} partition={} offset={} key={} eventId={} orderId={} handlingOutcome=SkippedDuplicateEvent",
					record.topic(), record.partition(), record.offset(), record.key(), command.eventId(), command.orderId()
			);
			case PaymentOutcomeResult.SkippedSameOutcome skipped -> log.warn(
					"Payment event handled topic={} partition={} offset={} key={} eventId={} orderId={} handlingOutcome=SkippedSameOutcome paymentOutcome={}",
					record.topic(), record.partition(), record.offset(), record.key(), command.eventId(), command.orderId(),
					skipped.outcome()
			);
			case PaymentOutcomeResult.SkippedLateFailure ignored -> log.info(
					"Payment event handled topic={} partition={} offset={} key={} eventId={} orderId={} handlingOutcome=SkippedLateFailure paymentOutcome=FAILED",
					record.topic(), record.partition(), record.offset(), record.key(), command.eventId(), command.orderId()
			);
		}
	}

}