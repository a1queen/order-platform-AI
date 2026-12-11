package com.orderplatform.order_service.infrastructure.outbox;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.domain.MonetaryAmount;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public class OutboxEventJsonSerializer {

	private static final DateTimeFormatter OCCURRED_AT_FORMATTER = new DateTimeFormatterBuilder()
			.appendInstant(6)
			.toFormatter();

	private final JsonMapper jsonMapper;

	public OutboxEventJsonSerializer(JsonMapper jsonMapper) {
		this.jsonMapper = Objects.requireNonNull(jsonMapper, "jsonMapper must not be null");
	}

	public String serialize(OrderCreatedEvent event) {
		Objects.requireNonNull(event, "event must not be null");

		OrderCreatedEvent.Payload payload = event.payload();
		List<ItemJson> itemJsons = payload.items().stream()
				.map(item -> new ItemJson(
						item.productId(),
						item.quantity(),
						formatMoney(item.unitPrice())
				))
				.toList();

		PayloadJson payloadJson = new PayloadJson(
				payload.orderId(),
				payload.customerId(),
				payload.currency(),
				formatMoney(payload.totalAmount()),
				payload.status().name(),
				itemJsons
		);

		EnvelopeJson envelopeJson = new EnvelopeJson(
				event.eventId(),
				event.eventType(),
				event.schemaVersion(),
				formatOccurredAt(event.occurredAt()),
				event.aggregateId(),
				payloadJson
		);

		return jsonMapper.writeValueAsString(envelopeJson);
	}

	private static String formatOccurredAt(Instant instant) {
		return OCCURRED_AT_FORMATTER.format(instant.truncatedTo(ChronoUnit.MICROS));
	}

	private static String formatMoney(BigDecimal amount) {
		return amount.setScale(MonetaryAmount.MAX_SCALE, RoundingMode.UNNECESSARY).toPlainString();
	}

	private record EnvelopeJson(
			UUID eventId,
			String eventType,
			int schemaVersion,
			String occurredAt,
			UUID aggregateId,
			PayloadJson payload
	) {
	}

	private record PayloadJson(
			UUID orderId,
			UUID customerId,
			String currency,
			String totalAmount,
			String status,
			List<ItemJson> items
	) {
	}

	private record ItemJson(
			UUID productId,
			int quantity,
			String unitPrice
	) {
	}

}
