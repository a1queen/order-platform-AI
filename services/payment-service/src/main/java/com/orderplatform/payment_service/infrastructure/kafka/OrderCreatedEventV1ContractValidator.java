package com.orderplatform.payment_service.infrastructure.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SchemaRegistryConfig;
import com.networknt.schema.SpecificationVersion;
import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Offline single-parse JSON Schema Draft 2020-12 contract validator and mapper for {@code order.created} ({@code v1})
 * events consumed from {@code order.events}.
 * <p>
 * Performs staged header-first dispatch before JSON parsing, rejecting duplicate required headers before dispatch. A
 * present, trimmed unknown {@code event-type} returns {@link Optional#empty()} so the consumer can skip and acknowledge
 * unrelated event types cleanly; missing, malformed, or contract-violating {@code order.created} events throw
 * non-retryable {@link InboundEventContractException}.
 */
@Component
public class OrderCreatedEventV1ContractValidator {

	public static final String HEADER_EVENT_ID = "event-id";
	public static final String HEADER_EVENT_TYPE = "event-type";
	public static final String HEADER_SCHEMA_VERSION = "schema-version";
	public static final String EVENT_TYPE_ORDER_CREATED = "order.created";
	public static final int SUPPORTED_SCHEMA_VERSION = 1;
	public static final String SUPPORTED_SCHEMA_VERSION_HEADER = "1";
	public static final String SCHEMA_CLASSPATH_RESOURCE = "/contracts/events/order-created.v1.schema.json";

	private static final Pattern CANONICAL_UUID_PATTERN = Pattern.compile(
			"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
	);
	private static final Pattern STRICT_MICROSECOND_UTC_PATTERN = Pattern.compile(
			"^\\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\\d|3[01])T([01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d\\.\\d{6}Z$"
	);
	private static final Pattern POSITIVE_SCALE4_MONEY_PATTERN = Pattern.compile(
			"^(0|[1-9]\\d{0,14})\\.\\d{4}$"
	);

	private final JsonMapper jsonMapper;
	private final Schema orderCreatedV1Schema;

	public OrderCreatedEventV1ContractValidator() {
		this.jsonMapper = JsonMapper.builder()
				.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
				.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
				.build();
		this.orderCreatedV1Schema = loadOfflineSchema(SCHEMA_CLASSPATH_RESOURCE);
	}

	/**
	 * Dispatches by {@code event-type} header, validates an {@code order.created} ({@code v1}) record against the
	 * offline JSON Schema and explicit Java format/cross-field invariants, and maps it to a
	 * {@link ProcessOrderCreatedPaymentCommand}.
	 *
	 * @return {@link Optional#empty()} when a present, valid-trimmed {@code event-type} header identifies an unrelated
	 * event type; otherwise the validated command
	 */
	public Optional<ProcessOrderCreatedPaymentCommand> validateAndMap(
			String recordKey,
			Headers headers,
			String payloadJson
	) {
		rejectDuplicateRequiredHeaders(headers);
		String eventTypeHeader = requireStrictTrimmedHeader(headers, HEADER_EVENT_TYPE);
		if (!EVENT_TYPE_ORDER_CREATED.equals(eventTypeHeader)) {
			return Optional.empty();
		}

		String schemaVersionHeader = requireStrictTrimmedHeader(headers, HEADER_SCHEMA_VERSION);
		if (!SUPPORTED_SCHEMA_VERSION_HEADER.equals(schemaVersionHeader)) {
			throw new InboundEventContractException(
					"Unsupported " + HEADER_SCHEMA_VERSION + " header for event-type '"
							+ EVENT_TYPE_ORDER_CREATED + "'; expected '"
							+ SUPPORTED_SCHEMA_VERSION_HEADER + "'"
			);
		}

		UUID headerEventId = parseCanonicalUuid(
				requireStrictTrimmedHeader(headers, HEADER_EVENT_ID),
				"header '" + HEADER_EVENT_ID + "'"
		);
		UUID keyOrderId = parseCanonicalUuid(recordKey, "Kafka record key");

		if (payloadJson == null || payloadJson.isBlank()) {
			throw new InboundEventContractException("Event payload must not be null or blank");
		}

		JsonNode root = parseJsonObject(payloadJson);
		validateAgainstSchema(root);

		UUID bodyEventId = parseCanonicalUuid(root.get("eventId").asString(), "eventId");
		String bodyEventType = root.get("eventType").asString();
		int bodySchemaVersion = parseStrictInt(root.get("schemaVersion"), "schemaVersion");
		Instant occurredAt = parseStrictOccurredAt(root.get("occurredAt").asString());
		UUID aggregateId = parseCanonicalUuid(root.get("aggregateId").asString(), "aggregateId");

		JsonNode payload = root.get("payload");
		UUID payloadOrderId = parseCanonicalUuid(payload.get("orderId").asString(), "payload.orderId");
		parseCanonicalUuid(payload.get("customerId").asString(), "payload.customerId");
		String currency = payload.get("currency").asString();
		BigDecimal totalAmount = parsePositiveScale4Amount(payload.get("totalAmount").asString(), "payload.totalAmount");

		validateItems(payload.get("items"));

		if (!keyOrderId.equals(aggregateId) || !aggregateId.equals(payloadOrderId)) {
			throw new InboundEventContractException(
					"Cross-field order identifier mismatch: key=" + keyOrderId
							+ ", aggregateId=" + aggregateId
							+ ", payload.orderId=" + payloadOrderId
			);
		}
		if (!headerEventId.equals(bodyEventId)) {
			throw new InboundEventContractException(
					"Cross-field eventId mismatch: header=" + headerEventId + ", body=" + bodyEventId
			);
		}
		if (!eventTypeHeader.equals(bodyEventType)) {
			throw new InboundEventContractException(
					"Cross-field eventType mismatch between header and payload"
			);
		}
		if (bodySchemaVersion != SUPPORTED_SCHEMA_VERSION) {
			throw new InboundEventContractException(
					"Cross-field schemaVersion mismatch between header and payload"
			);
		}

		return Optional.of(ProcessOrderCreatedPaymentCommand.of(
				bodyEventId,
				payloadOrderId,
				totalAmount,
				currency,
				occurredAt
		));
	}

	private JsonNode parseJsonObject(String payloadJson) {
		final JsonNode root;
		try {
			root = jsonMapper.readTree(payloadJson);
		}
		catch (JacksonException ex) {
			throw new InboundEventContractException("Malformed JSON payload", ex);
		}
		if (root == null || !root.isObject()) {
			throw new InboundEventContractException("Event payload root must be a JSON object");
		}
		return root;
	}

	private static void rejectDuplicateRequiredHeaders(Headers headers) {
		if (headers == null) {
			return;
		}
		rejectDuplicateHeader(headers, HEADER_EVENT_ID);
		rejectDuplicateHeader(headers, HEADER_EVENT_TYPE);
		rejectDuplicateHeader(headers, HEADER_SCHEMA_VERSION);
	}

	private static void rejectDuplicateHeader(Headers headers, String headerName) {
		int count = 0;
		for (Header ignored : headers.headers(headerName)) {
			if (++count > 1) {
				throw new InboundEventContractException(
						"Kafka header '" + headerName + "' must appear exactly once"
				);
			}
		}
	}

	private void validateAgainstSchema(JsonNode root) {
		List<Error> errors = orderCreatedV1Schema.validate(root);
		if (!errors.isEmpty()) {
			String summary = errors.stream()
					.map(OrderCreatedEventV1ContractValidator::formatSchemaError)
					.distinct()
					.collect(Collectors.joining("; "));
			throw new InboundEventContractException("JSON Schema validation failed: " + summary);
		}
	}

	private static String formatSchemaError(Error error) {
		String rawPath = (error.getInstanceLocation() != null) ? error.getInstanceLocation().toString() : "";
		String path = rawPath.isEmpty() ? "/" : rawPath;
		String constraint = error.getKeyword();
		if (constraint == null || constraint.isBlank()) {
			constraint = error.getMessageKey();
		}
		if (constraint == null || constraint.isBlank()) {
			constraint = "schemaViolation";
		}
		return path + ": " + constraint;
	}

	private static void validateItems(JsonNode items) {
		for (int i = 0; i < items.size(); i++) {
			JsonNode item = items.get(i);
			String prefix = "payload.items[" + i + "]";
			parseCanonicalUuid(item.get("productId").asString(), prefix + ".productId");
			int quantity = parseStrictInt(item.get("quantity"), prefix + ".quantity");
			if (quantity < 1) {
				throw new InboundEventContractException(prefix + ".quantity must be at least 1");
			}
			parsePositiveScale4Amount(item.get("unitPrice").asString(), prefix + ".unitPrice");
		}
	}

	private static String requireStrictTrimmedHeader(Headers headers, String headerName) {
		if (headers == null) {
			throw new InboundEventContractException("Missing required Kafka headers (expected '" + headerName + "')");
		}
		Header header = headers.lastHeader(headerName);
		if (header == null || header.value() == null) {
			throw new InboundEventContractException("Missing required Kafka header '" + headerName + "'");
		}
		String value = decodeStrictUtf8(header.value(), headerName);
		if (value.isBlank() || !value.equals(value.strip())) {
			throw new InboundEventContractException(
					"Kafka header '" + headerName + "' must be non-blank and trimmed"
			);
		}
		return value;
	}

	private static String decodeStrictUtf8(byte[] bytes, String headerName) {
		CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
				.onMalformedInput(CodingErrorAction.REPORT)
				.onUnmappableCharacter(CodingErrorAction.REPORT);
		try {
			return decoder.decode(ByteBuffer.wrap(bytes)).toString();
		}
		catch (CharacterCodingException ex) {
			throw new InboundEventContractException(
					"Kafka header '" + headerName + "' contains invalid UTF-8 bytes",
					ex
			);
		}
	}

	private static UUID parseCanonicalUuid(String raw, String fieldName) {
		if (raw == null || !CANONICAL_UUID_PATTERN.matcher(raw).matches()) {
			throw new InboundEventContractException(fieldName + " must be a canonical 36-character UUID");
		}
		try {
			return UUID.fromString(raw);
		}
		catch (IllegalArgumentException ex) {
			throw new InboundEventContractException(fieldName + " is not a valid UUID", ex);
		}
	}

	private static Instant parseStrictOccurredAt(String raw) {
		if (raw == null || !STRICT_MICROSECOND_UTC_PATTERN.matcher(raw).matches()) {
			throw new InboundEventContractException(
					"occurredAt must be a 6-digit microsecond UTC ISO-8601 instant"
			);
		}
		try {
			return Instant.parse(raw);
		}
		catch (DateTimeParseException ex) {
			throw new InboundEventContractException("occurredAt is not a valid UTC calendar instant", ex);
		}
	}

	private static int parseStrictInt(JsonNode node, String fieldName) {
		if (node == null || !node.isInt()) {
			throw new InboundEventContractException(fieldName + " must be a 32-bit integer");
		}
		return node.asInt();
	}

	private static BigDecimal parsePositiveScale4Amount(String raw, String fieldName) {
		if (raw == null || !POSITIVE_SCALE4_MONEY_PATTERN.matcher(raw).matches()) {
			throw new InboundEventContractException(
					fieldName + " must be a positive decimal string with exactly 4 fractional digits"
			);
		}
		final BigDecimal amount;
		try {
			amount = new BigDecimal(raw);
		}
		catch (NumberFormatException ex) {
			throw new InboundEventContractException(fieldName + " is not a valid decimal string", ex);
		}
		if (amount.scale() != 4 || amount.signum() <= 0) {
			throw new InboundEventContractException(
					fieldName + " must have scale 4 and be strictly positive"
			);
		}
		return amount;
	}

	private static Schema loadOfflineSchema(String classpathResource) {
		String schemaContent;
		try (InputStream stream = OrderCreatedEventV1ContractValidator.class.getResourceAsStream(classpathResource)) {
			if (stream == null) {
				throw new IllegalStateException(
						"Required JSON Schema classpath resource not found: " + classpathResource
				);
			}
			schemaContent = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
		}
		catch (IOException ex) {
			throw new IllegalStateException(
					"Failed to read JSON Schema classpath resource: " + classpathResource,
					ex
			);
		}

		SchemaRegistryConfig config = SchemaRegistryConfig.builder()
				.formatAssertionsEnabled(false)
				.build();
		SchemaRegistry registry = SchemaRegistry.withDefaultDialect(
				SpecificationVersion.DRAFT_2020_12,
				builder -> builder
						.schemaRegistryConfig(config)
						.schemaLoader(loader -> loader.fetchRemoteResources(false))
		);
		Schema schema = registry.getSchema(schemaContent, InputFormat.JSON);
		schema.initializeValidators();
		return schema;
	}

}
