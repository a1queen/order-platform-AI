package com.orderplatform.order_service.infrastructure.kafka;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import com.orderplatform.order_service.application.PaymentOutcome;
import com.orderplatform.order_service.application.PaymentOutcomeCommand;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentOutcomeEventV1ValidatorTest {

	private static final String EVENT_ID = "10000000-0000-4000-8000-000000000001";
	private static final String ORDER_ID = "99999999-8888-7777-6666-555555555555";
	private static final String PAYMENT_ID = "20000000-0000-4000-8000-000000000001";
	private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

	private final PaymentOutcomeEventV1Validator validator = new PaymentOutcomeEventV1Validator();

	@TestFactory
	Stream<DynamicTest> validatesSharedGoldenFixturesDynamically() throws IOException, URISyntaxException {
		Path examplesDirectory = Path.of(getClass().getResource("/contracts/events/examples").toURI());
		try (Stream<Path> paths = Files.list(examplesDirectory)) {
			List<Path> fixtures = paths.filter(path -> path.getFileName().toString().startsWith("payment-"))
					.sorted()
					.toList();
			return fixtures.stream().map(this::fixtureTest);
		}
	}

	@Test
	void mapsScaleFourAmountDirectlyFromTheJsonString() {
		String json = validJson().replace("149.9900", "0.0042");
		PaymentOutcomeCommand command = validate(json, ORDER_ID, headers(EVENT_ID, "payment.succeeded", "1"))
				.orElseThrow();

		assertThat(command.amount()).isEqualTo(new BigDecimal("0.0042"));
		assertThat(command.amount().scale()).isEqualTo(4);
	}

	@Test
	void skipsUnknownSingleTrimmedTypeWithoutParsingPayloadOrCheckingOtherHeaders() {
		RecordHeaders headers = new RecordHeaders();
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE,
				"payment.refunded".getBytes(StandardCharsets.UTF_8));

		assertThat(validate("not-json", null, headers)).isEmpty();
	}

	@Test
	void rejectsDuplicateRequiredHeaders() {
		RecordHeaders headers = headers(EVENT_ID, "payment.succeeded", "1");
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE,
				"payment.succeeded".getBytes(StandardCharsets.UTF_8));

		assertSafeFailure(() -> validate(validJson(), ORDER_ID, headers), "HEADER_COUNT_EVENT-TYPE");
	}

	@Test
	void rejectsInvalidUtf8HeaderWithoutRetainingDecoderCause() {
		RecordHeaders headers = new RecordHeaders();
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, EVENT_ID.getBytes(StandardCharsets.UTF_8));
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, new byte[] {(byte) 0xc3, 0x28});
		headers.add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, "1".getBytes(StandardCharsets.UTF_8));

		assertSafeFailure(() -> validate(validJson(), ORDER_ID, headers), "HEADER_UTF8_EVENT-TYPE");
	}

	@Test
	void rejectsMissingUntrimmedAndUnsupportedRequiredHeaders() {
		assertSafeFailure(() -> validate(validJson(), ORDER_ID, new RecordHeaders()), "HEADER_COUNT_EVENT-TYPE");
		assertSafeFailure(() -> validate(validJson(), ORDER_ID,
				headers(EVENT_ID, " payment.succeeded", "1")), "HEADER_FORMAT_EVENT-TYPE");
		assertSafeFailure(() -> validate(validJson(), ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "2")), "SCHEMA_VERSION_UNSUPPORTED");
	}

	@Test
	void wrapsJsonAndSchemaFailuresWithoutPayloadOrOriginalCause() {
		String secret = "PAYLOAD_VALUE_SECRET_84729";
		assertSafeFailure(() -> validate("{ " + secret, ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "JSON_MALFORMED", secret);

		String invalidSchemaJson = validJson().replace("149.9900", secret);
		assertSafeFailure(() -> validate(invalidSchemaJson, ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "SCHEMA_", secret);
	}

	@Test
	void validatesCurrencyAndCalendarTimestampBeyondSchemaPatterns() {
		String invalidCurrency = validJson().replace("PLN", "ZZZ");
		assertSafeFailure(() -> validate(invalidCurrency, ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "CURRENCY_UNKNOWN", "ZZZ");

		String invalidTimestamp = validJson().replace("2026-05-01T12:35:01.654321Z", "2026-02-31T12:35:01.654321Z");
		assertSafeFailure(() -> validate(invalidTimestamp, ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "OCCURRED_AT_INVALID", "2026-02-31");
	}

	@Test
	void rejectsRecordKeyAndAggregateIdentityMismatchWithSafeFailure() {
		assertSafeFailure(() -> validate(validJson(), PAYMENT_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "ORDER_IDENTITY_MISMATCH", ORDER_ID, PAYMENT_ID);

		String mismatchedEnvelope = validJson().replace(ORDER_ID, PAYMENT_ID);
		assertSafeFailure(() -> validate(mismatchedEnvelope, ORDER_ID,
				headers(EVENT_ID, "payment.succeeded", "1")), "ORDER_IDENTITY_MISMATCH", ORDER_ID, PAYMENT_ID);
	}

	@Test
	void rejectsEventIdHeaderEnvelopeMismatch() {
		String otherEventId = "10000000-0000-4000-8000-000000000002";
		assertSafeFailure(() -> validate(validJson(), ORDER_ID,
				headers(otherEventId, "payment.succeeded", "1")), "EVENT_ID_MISMATCH", EVENT_ID, otherEventId);
	}

	private DynamicTest fixtureTest(Path path) {
		String fixtureName = path.getFileName().toString();
		boolean shouldBeValid = fixtureName.matches(".*\\.valid[^/]*\\.json$");
		return DynamicTest.dynamicTest(fixtureName, () -> {
			String json = Files.readString(path, StandardCharsets.UTF_8);
			JsonNode root = JSON_MAPPER.readTree(json);
			String eventType = fixtureName.startsWith("payment-failed") ? "payment.failed" : "payment.succeeded";
			String eventId = textOr(root.get("eventId"), EVENT_ID);
			String orderId = textOr(root.path("payload").get("orderId"), ORDER_ID);
			String schemaVersion = root.get("schemaVersion") != null && root.get("schemaVersion").isInt()
					? root.get("schemaVersion").asString()
					: "1";
			if (shouldBeValid) {
				Optional<PaymentOutcomeCommand> command = validate(json, orderId, headers(eventId, eventType, schemaVersion));
				assertThat(command).isPresent();
				assertThat(command.orElseThrow().outcome()).isEqualTo(
						eventType.equals("payment.succeeded") ? PaymentOutcome.SUCCEEDED : PaymentOutcome.FAILED
				);
			}
			else {
				assertThatThrownBy(() -> validate(json, orderId, headers(eventId, eventType, schemaVersion)))
						.isInstanceOf(InboundPaymentEventContractException.class);
			}
		});
	}

	private static String textOr(JsonNode node, String fallback) {
		return node != null && node.isTextual() ? node.asString() : fallback;
	}

	private Optional<PaymentOutcomeCommand> validate(String json, String recordKey, RecordHeaders headers) {
		return validator.validateAndMap(recordKey, headers, json);
	}

	private static RecordHeaders headers(String eventId, String eventType, String schemaVersion) {
		RecordHeaders headers = new RecordHeaders();
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
		headers.add(PaymentOutcomeEventV1Validator.HEADER_EVENT_TYPE, eventType.getBytes(StandardCharsets.UTF_8));
		headers.add(PaymentOutcomeEventV1Validator.HEADER_SCHEMA_VERSION, schemaVersion.getBytes(StandardCharsets.UTF_8));
		return headers;
	}

	private static String validJson() {
		return """
				{
				  "eventId": "%s",
				  "eventType": "payment.succeeded",
				  "schemaVersion": 1,
				  "occurredAt": "2026-05-01T12:35:01.654321Z",
				  "aggregateId": "%s",
				  "payload": {
				    "paymentId": "%s",
				    "orderId": "%s",
				    "amount": "149.9900",
				    "currency": "PLN",
				    "provider": "BLIK",
				    "providerReference": "provider-reference",
				    "status": "SUCCEEDED"
				  }
				}
				""".formatted(EVENT_ID, ORDER_ID, PAYMENT_ID, ORDER_ID);
	}

	private static void assertSafeFailure(Runnable action, String expectedCode, String... forbiddenText) {
		assertThatThrownBy(action::run)
				.isInstanceOf(InboundPaymentEventContractException.class)
				.satisfies(exception -> {
					InboundPaymentEventContractException contractException =
							(InboundPaymentEventContractException) exception;
					assertThat(contractException.getMessage()).contains(expectedCode);
					assertThat(contractException.getCause()).isNull();
					for (String forbidden : forbiddenText) {
						assertThat(contractException.getMessage()).doesNotContain(forbidden);
					}
				});
	}

}