package com.orderplatform.payment_service.infrastructure.outbox;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.event.PaymentEvent;
import com.orderplatform.payment_service.application.event.PaymentFailedEvent;
import com.orderplatform.payment_service.application.event.PaymentSucceededEvent;
import com.orderplatform.payment_service.domain.Payment;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class PaymentEventJsonSerializer {

	private static final DateTimeFormatter OCCURRED_AT_FORMATTER = new DateTimeFormatterBuilder()
			.appendInstant(6)
			.toFormatter(Locale.ROOT)
			.withZone(ZoneOffset.UTC);

	private final JsonMapper jsonMapper;

	public PaymentEventJsonSerializer(JsonMapper jsonMapper) {
		this.jsonMapper = Objects.requireNonNull(jsonMapper, "jsonMapper must not be null");
	}

	public String serialize(PaymentEvent event) {
		Objects.requireNonNull(event, "event must not be null");

		Payment payment = event.payment();
		Object payloadJson;
		String eventType;
		int schemaVersion;
		if (event instanceof PaymentSucceededEvent) {
			eventType = PaymentSucceededEvent.EVENT_TYPE;
			schemaVersion = PaymentSucceededEvent.SCHEMA_VERSION;
			payloadJson = new PaymentSucceededPayloadJson(
					payment.id(),
					payment.orderId(),
					formatMoney(payment.money().amount()),
					payment.money().currency(),
					payment.provider().code(),
					payment.providerReference(),
					payment.status().name()
			);
		}
		else if (event instanceof PaymentFailedEvent) {
			eventType = PaymentFailedEvent.EVENT_TYPE;
			schemaVersion = PaymentFailedEvent.SCHEMA_VERSION;
			payloadJson = new PaymentFailedPayloadJson(
					payment.id(),
					payment.orderId(),
					formatMoney(payment.money().amount()),
					payment.money().currency(),
					payment.provider().code(),
					payment.providerReference(),
					payment.failureReason(),
					payment.status().name()
			);
		}
		else {
			throw new IllegalArgumentException("Unsupported payment event type: " + event.getClass().getName());
		}

		return jsonMapper.writeValueAsString(new EnvelopeJson(
				event.eventId(),
				eventType,
				schemaVersion,
				formatOccurredAt(event.occurredAt()),
				event.orderId(),
				payloadJson
		));
	}

	static String formatMoney(BigDecimal amount) {
		return amount.setScale(4, RoundingMode.UNNECESSARY).toPlainString();
	}

	private static String formatOccurredAt(Instant instant) {
		return OCCURRED_AT_FORMATTER.format(instant.truncatedTo(ChronoUnit.MICROS));
	}

	private record EnvelopeJson(
			UUID eventId,
			String eventType,
			int schemaVersion,
			String occurredAt,
			UUID aggregateId,
			Object payload
	) {
	}

	private record PaymentSucceededPayloadJson(
			UUID paymentId,
			UUID orderId,
			String amount,
			String currency,
			String provider,
			String providerReference,
			String status
	) {
	}

	private record PaymentFailedPayloadJson(
			UUID paymentId,
			UUID orderId,
			String amount,
			String currency,
			String provider,
			@JsonInclude(JsonInclude.Include.ALWAYS) String providerReference,
			String failureReason,
			String status
	) {
	}

}