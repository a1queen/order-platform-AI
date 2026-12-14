package com.orderplatform.order_service.infrastructure.kafka;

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
import java.util.Currency;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SchemaRegistryConfig;
import com.networknt.schema.SpecificationVersion;
import com.orderplatform.order_service.application.PaymentOutcome;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Component
public class PaymentOutcomeEventV1Validator {

	public static final String HEADER_EVENT_ID = "event-id";
	public static final String HEADER_EVENT_TYPE = "event-type";
	public static final String HEADER_SCHEMA_VERSION = "schema-version";
	public static final String EVENT_TYPE_PAYMENT_SUCCEEDED = "payment.succeeded";
	public static final String EVENT_TYPE_PAYMENT_FAILED = "payment.failed";
	public static final String SCHEMA_VERSION_HEADER = "1";
	public static final int SUPPORTED_SCHEMA_VERSION = 1;
	public static final String SUCCEEDED_SCHEMA_RESOURCE = "/contracts/events/payment-succeeded.v1.schema.json";
	public static final String FAILED_SCHEMA_RESOURCE = "/contracts/events/payment-failed.v1.schema.json";

	private static final Pattern CANONICAL_UUID_PATTERN = Pattern.compile(
			"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
	);
	private static final Pattern STRICT_MICROSECOND_UTC_PATTERN = Pattern.compile(
			"^\\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\\d|3[01])T([01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d\\.\\d{6}Z$"
	);
	private static final Pattern POSITIVE_SCALE4_MONEY_PATTERN = Pattern.compile(
			"^(0|[1-9]\\d{0,14})\\.\\d{4}$"
	);
	private static final Pattern ISO_CURRENCY_CODE_PATTERN = Pattern.compile("^[A-Z]{3}$");

	private final JsonMapper jsonMapper;
	private final Schema paymentSucceededV1Schema;
	private final Schema paymentFailedV1Schema;

	public PaymentOutcomeEventV1Validator() {
		this.jsonMapper = JsonMapper.builder()
				.enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
				.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
				.build();
		this.paymentSucceededV1Schema = loadOfflineSchema(SUCCEEDED_SCHEMA_RESOURCE);
		this.paymentFailedV1Schema = loadOfflineSchema(FAILED_SCHEMA_RESOURCE);
	}

	public Optional<PaymentOutcomeCommand> validateAndMap(String recordKey, Headers headers, String payloadJson) {
		String eventTypeHeader = requireStrictTrimmedHeader(headers, HEADER_EVENT_TYPE);
		if (!EVENT_TYPE_PAYMENT_SUCCEEDED.equals(eventTypeHeader)
				&& !EVENT_TYPE_PAYMENT_FAILED.equals(eventTypeHeader)) {
			return Optional.empty();
		}

		String eventIdHeader = requireStrictTrimmedHeader(headers, HEADER_EVENT_ID);
		String schemaVersionHeader = requireStrictTrimmedHeader(headers, HEADER_SCHEMA_VERSION);
		if (!SCHEMA_VERSION_HEADER.equals(schemaVersionHeader)) {
			throw new InboundPaymentEventContractException("SCHEMA_VERSION_UNSUPPORTED");
		}
		UUID headerEventId = parseCanonicalUuid(eventIdHeader, "HEADER_EVENT_ID_INVALID");
		UUID keyOrderId = parseCanonicalUuid(recordKey, "RECORD_KEY_INVALID");
		if (payloadJson == null || payloadJson.isBlank()) {
			throw new InboundPaymentEventContractException("PAYLOAD_EMPTY");
		}

		JsonNode root = parseJsonObject(payloadJson);
		validateAgainstSchema(root, eventTypeHeader);

		UUID bodyEventId = parseCanonicalUuid(root.get("eventId").asString(), "EVENT_ID_INVALID");
		String bodyEventType = root.get("eventType").asString();
		int bodySchemaVersion = parseStrictInt(root.get("schemaVersion"), "SCHEMA_VERSION_INVALID");
		Instant occurredAt = parseStrictOccurredAt(root.get("occurredAt").asString());
		UUID aggregateId = parseCanonicalUuid(root.get("aggregateId").asString(), "AGGREGATE_ID_INVALID");

		JsonNode payload = root.get("payload");
		UUID paymentId = parseCanonicalUuid(payload.get("paymentId").asString(), "PAYMENT_ID_INVALID");
		UUID payloadOrderId = parseCanonicalUuid(payload.get("orderId").asString(), "ORDER_ID_INVALID");
		BigDecimal amount = parsePositiveScale4Amount(payload.get("amount").asString());
		String currency = parseCurrency(payload.get("currency").asString());

		if (!keyOrderId.equals(aggregateId) || !aggregateId.equals(payloadOrderId)) {
			throw new InboundPaymentEventContractException("ORDER_IDENTITY_MISMATCH");
		}
		if (!headerEventId.equals(bodyEventId)) {
			throw new InboundPaymentEventContractException("EVENT_ID_MISMATCH");
		}
		if (!eventTypeHeader.equals(bodyEventType)) {
			throw new InboundPaymentEventContractException("EVENT_TYPE_MISMATCH");
		}
		if (bodySchemaVersion != SUPPORTED_SCHEMA_VERSION) {
			throw new InboundPaymentEventContractException("SCHEMA_VERSION_MISMATCH");
		}

		PaymentOutcome outcome = EVENT_TYPE_PAYMENT_SUCCEEDED.equals(bodyEventType)
				? PaymentOutcome.SUCCEEDED
				: PaymentOutcome.FAILED;
		return Optional.of(new PaymentOutcomeCommand(
				bodyEventId,
				payloadOrderId,
				paymentId,
				outcome,
				amount,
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
			throw new InboundPaymentEventContractException("JSON_MALFORMED");
		}
		if (root == null || !root.isObject()) {
			throw new InboundPaymentEventContractException("JSON_ROOT_NOT_OBJECT");
		}
		return root;
	}

	private void validateAgainstSchema(JsonNode root, String eventType) {
		Schema schema = EVENT_TYPE_PAYMENT_SUCCEEDED.equals(eventType)
				? paymentSucceededV1Schema
				: paymentFailedV1Schema;
		final List<Error> errors;
		try {
			errors = schema.validate(root);
		}
		catch (RuntimeException ex) {
			throw new InboundPaymentEventContractException("SCHEMA_VALIDATION_FAILED");
		}
		if (!errors.isEmpty()) {
			Error error = errors.getFirst();
			throw InboundPaymentEventContractException.schemaViolation(
					error.getInstanceLocation().toString(),
					ruleCode(error.getEvaluationPath().toString())
			);
		}
	}

	private static String ruleCode(String evaluationPath) {
		if (evaluationPath == null || evaluationPath.isBlank()) {
			return "UNKNOWN";
		}
		int lastSeparator = evaluationPath.lastIndexOf('/');
		return evaluationPath.substring(lastSeparator + 1);
	}

	private static String requireStrictTrimmedHeader(Headers headers, String headerName) {
		if (headers == null) {
			throw new InboundPaymentEventContractException("HEADER_MISSING_" + headerName.toUpperCase(java.util.Locale.ROOT));
		}
		Header found = null;
		int count = 0;
		for (Header header : headers.headers(headerName)) {
			found = header;
			count++;
		}
		if (count != 1) {
			throw new InboundPaymentEventContractException(
					"HEADER_COUNT_" + headerName.toUpperCase(java.util.Locale.ROOT)
			);
		}
		if (found == null || found.value() == null) {
			throw new InboundPaymentEventContractException("HEADER_NULL_" + headerName.toUpperCase(java.util.Locale.ROOT));
		}
		String value = decodeStrictUtf8(found.value(), headerName);
		if (value.isBlank() || !value.equals(value.strip())) {
			throw new InboundPaymentEventContractException("HEADER_FORMAT_" + headerName.toUpperCase(java.util.Locale.ROOT));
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
			throw new InboundPaymentEventContractException(
					"HEADER_UTF8_" + headerName.toUpperCase(java.util.Locale.ROOT)
			);
		}
	}

	private static UUID parseCanonicalUuid(String raw, String errorCode) {
		if (raw == null || !CANONICAL_UUID_PATTERN.matcher(raw).matches()) {
			throw new InboundPaymentEventContractException(errorCode);
		}
		try {
			return UUID.fromString(raw);
		}
		catch (IllegalArgumentException ex) {
			throw new InboundPaymentEventContractException(errorCode);
		}
	}

	private static Instant parseStrictOccurredAt(String raw) {
		if (raw == null || !STRICT_MICROSECOND_UTC_PATTERN.matcher(raw).matches()) {
			throw new InboundPaymentEventContractException("OCCURRED_AT_FORMAT");
		}
		try {
			return Instant.parse(raw);
		}
		catch (DateTimeParseException ex) {
			throw new InboundPaymentEventContractException("OCCURRED_AT_INVALID");
		}
	}

	private static int parseStrictInt(JsonNode node, String errorCode) {
		if (node == null || !node.isInt()) {
			throw new InboundPaymentEventContractException(errorCode);
		}
		return node.asInt();
	}

	private static BigDecimal parsePositiveScale4Amount(String raw) {
		if (raw == null || !POSITIVE_SCALE4_MONEY_PATTERN.matcher(raw).matches()) {
			throw new InboundPaymentEventContractException("AMOUNT_FORMAT");
		}
		final BigDecimal amount;
		try {
			amount = new BigDecimal(raw);
		}
		catch (NumberFormatException ex) {
			throw new InboundPaymentEventContractException("AMOUNT_INVALID");
		}
		if (amount.scale() != 4 || amount.signum() <= 0) {
			throw new InboundPaymentEventContractException("AMOUNT_RANGE");
		}
		return amount;
	}

	private static String parseCurrency(String currency) {
		if (currency == null || !ISO_CURRENCY_CODE_PATTERN.matcher(currency).matches()) {
			throw new InboundPaymentEventContractException("CURRENCY_FORMAT");
		}
		try {
			Currency.getInstance(currency);
		}
		catch (IllegalArgumentException ex) {
			throw new InboundPaymentEventContractException("CURRENCY_UNKNOWN");
		}
		return currency;
	}

	private static Schema loadOfflineSchema(String classpathResource) {
		String schemaContent;
		try (InputStream stream = PaymentOutcomeEventV1Validator.class.getResourceAsStream(classpathResource)) {
			if (stream == null) {
				throw new IllegalStateException("Required JSON Schema classpath resource not found: " + classpathResource);
			}
			schemaContent = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
		}
		catch (IOException ex) {
			throw new IllegalStateException("Failed to read JSON Schema classpath resource: " + classpathResource, ex);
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