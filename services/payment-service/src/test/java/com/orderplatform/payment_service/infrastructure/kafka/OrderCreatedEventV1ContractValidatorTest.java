package com.orderplatform.payment_service.infrastructure.kafka;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import com.orderplatform.payment_service.application.port.in.ProcessOrderCreatedPaymentCommand;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.PaymentDomainValidationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderCreatedEventV1ContractValidatorTest {

	private static final String FIXTURE_PATH = "/fixtures/order-created.v1.valid.json";
	private static final String FIXTURE_EVENT_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
	private static final String FIXTURE_ORDER_ID = "99999999-8888-7777-6666-555555555555";
	private static final String VALID_FIXTURE_JSON = loadFixture(FIXTURE_PATH);

	private final JsonMapper jsonMapper = JsonMapper.builder().build();
	private final OrderCreatedEventV1ContractValidator validator = new OrderCreatedEventV1ContractValidator();

	@Test
	void validatesRealOrderServiceFixtureAndMapsCommand() {
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		Optional<ProcessOrderCreatedPaymentCommand> result = validator.validateAndMap(
				FIXTURE_ORDER_ID,
				headers,
				VALID_FIXTURE_JSON
		);

		assertThat(result).contains(new ProcessOrderCreatedPaymentCommand(
				UUID.fromString(FIXTURE_EVENT_ID),
				UUID.fromString(FIXTURE_ORDER_ID),
				Money.of(new BigDecimal("21.4999"), "EUR"),
				Instant.parse("2026-05-01T12:34:56.123456Z")
		));
	}

	@Test
	void acceptsUppercaseHexUuidsWhenCanonicallyFormattedAndLogicallyEqual() {
		Headers headers = validHeaders(FIXTURE_EVENT_ID.toUpperCase(), "order.created", "1");

		Optional<ProcessOrderCreatedPaymentCommand> result = validator.validateAndMap(
				FIXTURE_ORDER_ID.toUpperCase(),
				headers,
				VALID_FIXTURE_JSON
		);

		assertThat(result).isPresent();
		assertThat(result.orElseThrow().eventId()).isEqualTo(UUID.fromString(FIXTURE_EVENT_ID));
		assertThat(result.orElseThrow().orderId()).isEqualTo(UUID.fromString(FIXTURE_ORDER_ID));
	}

	@Test
	void skipsUnknownEventTypeWithoutInspectingSchemaVersionKeyOrPayload() {
		RecordHeaders headers = new RecordHeaders();
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				"order.cancelled".getBytes(StandardCharsets.UTF_8));

		assertThat(validator.validateAndMap(null, headers, null)).isEmpty();
		assertThat(validator.validateAndMap("not-a-uuid", headers, "{malformed-json")).isEmpty();
	}

	@ParameterizedTest
	@ValueSource(strings = {
			OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID,
			OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
			OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION
	})
	void rejectsDuplicateRequiredHeadersBeforeSkippingUnknownEventType(String headerName) {
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.cancelled", "1");
		headers.add(headerName, duplicateHeaderValue(headerName).getBytes(StandardCharsets.UTF_8));

		assertThatThrownBy(() -> validator.validateAndMap(null, headers, null))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining(headerName)
				.hasMessageContaining("exactly once");
	}

	@Test
	void rejectsNullHeadersAndMissingOrNullHeaderValues() {
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, null, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-type");

		RecordHeaders emptyHeaders = new RecordHeaders();
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, emptyHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-type");

		RecordHeaders nullEventTypeValue = new RecordHeaders();
		nullEventTypeValue.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE, null);
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, nullEventTypeValue, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-type");
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "   ", " order.created", "order.created ", " order.cancelled " })
	void rejectsBlankOrUntrimmedEventTypeHeader(String eventType) {
		Headers headers = validHeaders(FIXTURE_EVENT_ID, eventType, "1");

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-type");
	}

	@Test
	void rejectsMalformedUtf8BytesInEventTypeHeaderInsteadOfSkipping() {
		RecordHeaders headers = new RecordHeaders();
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE, new byte[] { (byte) 0xC3, (byte) 0x28 });

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("invalid UTF-8");
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "   ", " 1", "1 ", "2", "0", "v1", "abc" })
	void rejectsMissingBlankUntrimmedOrUnsupportedSchemaVersionHeader(String schemaVersion) {
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.created", schemaVersion);

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("schema-version");
	}

	@Test
	void rejectsMissingSchemaVersionOrEventIdHeadersForOrderCreated() {
		RecordHeaders missingSchemaVersion = new RecordHeaders();
		missingSchemaVersion.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				"order.created".getBytes(StandardCharsets.UTF_8));
		missingSchemaVersion.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID,
				FIXTURE_EVENT_ID.getBytes(StandardCharsets.UTF_8));

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, missingSchemaVersion, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("schema-version");

		RecordHeaders missingEventId = new RecordHeaders();
		missingEventId.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE,
				"order.created".getBytes(StandardCharsets.UTF_8));
		missingEventId.add(OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION,
				"1".getBytes(StandardCharsets.UTF_8));

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, missingEventId, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-id");
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "   ", "not-a-uuid", "1-2-3-4-5" })
	void rejectsInvalidEventIdHeaderAndRecordKey(String invalidUuid) {
		Headers invalidEventIdHeaders = validHeaders(invalidUuid, "order.created", "1");
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, invalidEventIdHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("event-id");

		Headers validHeaders = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");
		assertThatThrownBy(() -> validator.validateAndMap(invalidUuid, validHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("Kafka record key");
	}

	@Test
	void rejectsNullBlankMalformedTrailingTokenAndNonObjectPayloads() {
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, null))
				.isInstanceOf(InboundEventContractException.class);
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, "   "))
				.isInstanceOf(InboundEventContractException.class);
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, "{not-valid-json"))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("Malformed JSON");
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, VALID_FIXTURE_JSON + " trailing"))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("Malformed JSON");
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, "[]"))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("JSON object");
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("invalidSchemaAndFormatMutations")
	void rejectsSchemaViolationsAndExplicitJavaFormatEdgeCases(
			String scenario,
			Consumer<ObjectNode> mutator
	) {
		ObjectNode mutated = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		mutator.accept(mutated);
		String mutatedJson = jsonMapper.writeValueAsString(mutated);
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, mutatedJson))
				.as("Expected contract violation for scenario: %s", scenario)
				.isInstanceOf(InboundEventContractException.class);
	}

	static Stream<Arguments> invalidSchemaAndFormatMutations() {
		return Stream.of(
				Arguments.of("missing required payload",
						(Consumer<ObjectNode>) root -> root.remove("payload")),
				Arguments.of("additionalProperties on envelope",
						(Consumer<ObjectNode>) root -> root.put("extra", "forbidden")),
				Arguments.of("additionalProperties on payload",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("extra", true)),
				Arguments.of("additionalProperties on item",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("discount", "1.0000")),
				Arguments.of("wrong eventType in body",
						(Consumer<ObjectNode>) root -> root.put("eventType", "order.updated")),
				Arguments.of("wrong schemaVersion in body",
						(Consumer<ObjectNode>) root -> root.put("schemaVersion", 2)),
				Arguments.of("occurredAt without fractional digits",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:34:56Z")),
				Arguments.of("occurredAt with 3 fractional digits",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:34:56.123Z")),
				Arguments.of("occurredAt with impossible calendar date Feb 30",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-02-30T12:34:56.123456Z")),
				Arguments.of("wrong order status",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("status", "PAID")),
				Arguments.of("numeric totalAmount instead of string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", 21.4999)),
				Arguments.of("zero totalAmount string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", "0.0000")),
				Arguments.of("2-decimal totalAmount string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", "21.50")),
				Arguments.of("lowercase currency",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("currency", "eur")),
				Arguments.of("empty items array",
						(Consumer<ObjectNode>) root -> ((ArrayNode) root.get("payload").get("items")).removeAll()),
				Arguments.of("zero item quantity",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("quantity", 0)),
				Arguments.of("64-bit integer overflow item quantity",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("quantity", 3_000_000_000L)),
				Arguments.of("zero item unitPrice",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("unitPrice", "0.0000")),
				Arguments.of("invalid customerId UUID",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("customerId", "bad-uuid")),
				Arguments.of("invalid item productId UUID",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("productId", "bad-uuid"))
		);
	}

	@Test
	void rejectsCrossFieldMismatchesBetweenKeyHeadersAndBody() {
		String differentUuid = "00000000-0000-0000-0000-000000000001";
		Headers matchingHeaders = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		// Kafka key != aggregateId / payload.orderId
		assertThatThrownBy(() -> validator.validateAndMap(differentUuid, matchingHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("order identifier mismatch");

		// event-id header != body.eventId
		Headers mismatchedEventIdHeaders = validHeaders(differentUuid, "order.created", "1");
		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, mismatchedEventIdHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("eventId mismatch");

		// aggregateId != payload.orderId
		ObjectNode mismatchedOrderId = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		((ObjectNode) mismatchedOrderId.get("payload")).put("orderId", differentUuid);
		String mismatchedOrderIdJson = jsonMapper.writeValueAsString(mismatchedOrderId);

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, matchingHeaders, mismatchedOrderIdJson))
				.isInstanceOf(InboundEventContractException.class)
				.hasMessageContaining("order identifier mismatch");
	}

	@Test
	void rejectsNonIso4217CurrencyViaDomainValidationException() {
		ObjectNode invalidCurrency = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		((ObjectNode) invalidCurrency.get("payload")).put("currency", "ZZZ");
		String invalidCurrencyJson = jsonMapper.writeValueAsString(invalidCurrency);
		Headers headers = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, headers, invalidCurrencyJson))
				.isInstanceOf(PaymentDomainValidationException.class)
				.hasMessageContaining("ISO-4217");
	}

	@Test
	void doesNotEchoRawUntrustedHeaderOrSchemaValidationValuesInExceptionMessages() {
		String headerSentinel = "v99-untrusted-header-sentinel";
		Headers badSchemaHeaders = validHeaders(FIXTURE_EVENT_ID, "order.created", headerSentinel);

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, badSchemaHeaders, VALID_FIXTURE_JSON))
				.isInstanceOf(InboundEventContractException.class)
				.satisfies(ex -> assertThat(ex.getMessage())
						.contains("schema-version")
						.doesNotContain(headerSentinel));

		String statusSentinel = "UNTRUSTED_STATUS_SENTINEL";
		String amountSentinel = "UNTRUSTED_AMOUNT_SENTINEL";
		String eventTypeSentinel = "UNTRUSTED_EVENT_TYPE_SENTINEL";
		ObjectNode invalidValues = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		invalidValues.put("eventType", eventTypeSentinel);
		((ObjectNode) invalidValues.get("payload")).put("status", statusSentinel);
		((ObjectNode) invalidValues.get("payload")).put("totalAmount", amountSentinel);
		String invalidValuesJson = jsonMapper.writeValueAsString(invalidValues);
		Headers validHeaders = validHeaders(FIXTURE_EVENT_ID, "order.created", "1");

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, validHeaders, invalidValuesJson))
				.isInstanceOf(InboundEventContractException.class)
				.satisfies(ex -> assertThat(ex.getMessage())
						.startsWith("JSON Schema validation failed:")
						.contains("/eventType: const", "/payload/status: const", "/payload/totalAmount: pattern")
						.doesNotContain(statusSentinel, amountSentinel, eventTypeSentinel));

		String extraKeySentinel = "untrusted_extra_key_sentinel";
		String extraValSentinel = "untrusted_extra_val_sentinel";
		ObjectNode extraProperty = (ObjectNode) jsonMapper.readTree(VALID_FIXTURE_JSON);
		((ObjectNode) extraProperty.get("payload")).put(extraKeySentinel, extraValSentinel);
		String extraPropertyJson = jsonMapper.writeValueAsString(extraProperty);

		assertThatThrownBy(() -> validator.validateAndMap(FIXTURE_ORDER_ID, validHeaders, extraPropertyJson))
				.isInstanceOf(InboundEventContractException.class)
				.satisfies(ex -> assertThat(ex.getMessage())
						.startsWith("JSON Schema validation failed:")
						.contains("/payload: additionalProperties")
						.doesNotContain(extraKeySentinel, extraValSentinel));
	}

	private static Headers validHeaders(String eventId, String eventType, String schemaVersion) {
		RecordHeaders headers = new RecordHeaders();
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
		headers.add(OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION,
				schemaVersion.getBytes(StandardCharsets.UTF_8));
		return headers;
	}

	private static String duplicateHeaderValue(String headerName) {
		return switch (headerName) {
			case OrderCreatedEventV1ContractValidator.HEADER_EVENT_ID -> FIXTURE_EVENT_ID;
			case OrderCreatedEventV1ContractValidator.HEADER_EVENT_TYPE -> "order.cancelled";
			case OrderCreatedEventV1ContractValidator.HEADER_SCHEMA_VERSION -> "1";
			default -> throw new IllegalArgumentException("Unsupported required header: " + headerName);
		};
	}

	private static String loadFixture(String classpathPath) {
		try (InputStream stream = OrderCreatedEventV1ContractValidatorTest.class.getResourceAsStream(classpathPath)) {
			if (stream == null) {
				throw new IllegalStateException("Fixture not found on classpath: " + classpathPath);
			}
			return new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
		}
		catch (IOException ex) {
			throw new IllegalStateException("Failed to read fixture: " + classpathPath, ex);
		}
	}

}
