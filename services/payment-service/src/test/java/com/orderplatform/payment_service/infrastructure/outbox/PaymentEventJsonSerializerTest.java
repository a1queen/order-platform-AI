package com.orderplatform.payment_service.infrastructure.outbox;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import com.orderplatform.payment_service.application.event.PaymentFailedEvent;
import com.orderplatform.payment_service.application.event.PaymentSucceededEvent;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PaymentStatus;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentEventJsonSerializerTest {

	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final Schema PAYMENT_SUCCEEDED_V1_SCHEMA = loadSchema(
			"/contracts/events/payment-succeeded.v1.schema.json"
	);
	private static final Schema PAYMENT_FAILED_V1_SCHEMA = loadSchema(
			"/contracts/events/payment-failed.v1.schema.json"
	);

	private final JsonMapper jsonMapper = JsonMapper.builder().build();
	private final PaymentEventJsonSerializer serializer = new PaymentEventJsonSerializer(jsonMapper);

	@Test
	void serializesSucceededEventWithFixedUtcTimestampAndScaleFourAmount() {
		Instant occurredAt = Instant.parse("2026-05-01T12:35:01.000000Z");
		Payment payment = payment(
				UUID.fromString("20000000-0000-4000-8000-000000000001"),
				new BigDecimal("149.9900"),
				"PLN",
				"BLIK",
				"blik-tx-99887766",
				null,
				PaymentStatus.SUCCEEDED,
				occurredAt
		);
		PaymentSucceededEvent event = new PaymentSucceededEvent(
				UUID.fromString("10000000-0000-4000-8000-000000000001"),
				ORDER_ID,
				occurredAt,
				payment
		);

		String json = serializer.serialize(event);

		assertConformsToSchema(PAYMENT_SUCCEEDED_V1_SCHEMA, json);
		JsonNode root = jsonMapper.readTree(json);
		assertThat(root.get("eventId").asString()).isEqualTo(event.eventId().toString());
		assertThat(root.get("eventType").asString()).isEqualTo("payment.succeeded");
		assertThat(root.get("schemaVersion").isInt()).isTrue();
		assertThat(root.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(root.get("occurredAt").asString()).isEqualTo("2026-05-01T12:35:01.000000Z");
		assertThat(root.get("aggregateId").asString()).isEqualTo(ORDER_ID.toString());

		JsonNode payload = root.get("payload");
		assertThat(payload.get("paymentId").asString()).isEqualTo(payment.id().toString());
		assertThat(payload.get("orderId").asString()).isEqualTo(ORDER_ID.toString());
		assertThat(payload.get("amount").asString()).isEqualTo("149.9900");
		assertThat(payload.get("currency").asString()).isEqualTo("PLN");
		assertThat(payload.get("provider").asString()).isEqualTo("BLIK");
		assertThat(payload.get("providerReference").asString()).isEqualTo("blik-tx-99887766");
		assertThat(payload.get("status").asString()).isEqualTo("SUCCEEDED");
		assertThat(payload.has("failureReason")).isFalse();
	}

	@Test
	void serializesFailedEventWithProviderReferenceAndTrailingZeroTimestamp() {
		Instant occurredAt = Instant.parse("2026-05-01T12:35:02.120000Z");
		Payment payment = payment(
				UUID.fromString("20000000-0000-4000-8000-000000000002"),
				new BigDecimal("21.0042"),
				"EUR",
				"STRIPE_CARD",
				"stripe-tx-12345",
				"Card declined by issuing bank",
				PaymentStatus.FAILED,
				occurredAt
		);
		PaymentFailedEvent event = new PaymentFailedEvent(
				UUID.fromString("10000000-0000-4000-8000-000000000002"),
				ORDER_ID,
				occurredAt,
				payment
		);

		String json = serializer.serialize(event);

		assertConformsToSchema(PAYMENT_FAILED_V1_SCHEMA, json);
		JsonNode root = jsonMapper.readTree(json);
		assertThat(root.get("eventType").asString()).isEqualTo("payment.failed");
		assertThat(root.get("occurredAt").asString()).isEqualTo("2026-05-01T12:35:02.120000Z");
		assertThat(root.get("aggregateId").asString()).isEqualTo(ORDER_ID.toString());

		JsonNode payload = root.get("payload");
		assertThat(payload.get("paymentId").asString()).isEqualTo(payment.id().toString());
		assertThat(payload.get("amount").asString()).isEqualTo("21.0042");
		assertThat(payload.get("providerReference").asString()).isEqualTo("stripe-tx-12345");
		assertThat(payload.get("failureReason").asString()).isEqualTo("Card declined by issuing bank");
		assertThat(payload.get("status").asString()).isEqualTo("FAILED");
	}

	@Test
	void serializesFailedEventWithExplicitNullProviderReference() {
		Instant occurredAt = Instant.parse("2026-05-01T12:35:03Z");
		Payment payment = payment(
				UUID.fromString("20000000-0000-4000-8000-000000000003"),
				new BigDecimal("2.0000"),
				"USD",
				"STRIPE_CARD",
				null,
				"Payment declined",
				PaymentStatus.FAILED,
				occurredAt
		);
		PaymentFailedEvent event = new PaymentFailedEvent(
				UUID.fromString("10000000-0000-4000-8000-000000000003"),
				ORDER_ID,
				occurredAt,
				payment
		);

		JsonMapper nonNullJsonMapper = JsonMapper.builder()
				.changeDefaultPropertyInclusion(ignored -> JsonInclude.Value.construct(
						JsonInclude.Include.NON_NULL,
						JsonInclude.Include.NON_NULL
				))
				.build();
		String json = new PaymentEventJsonSerializer(nonNullJsonMapper).serialize(event);

		assertConformsToSchema(PAYMENT_FAILED_V1_SCHEMA, json);
		JsonNode root = nonNullJsonMapper.readTree(json);
		assertThat(root.get("occurredAt").asString()).isEqualTo("2026-05-01T12:35:03.000000Z");
		assertThat(root.get("payload").get("providerReference").isNull()).isTrue();
	}

	@Test
	void rejectsAmountsThatCannotBeRepresentedAtScaleFourWithoutRounding() {
		assertThatThrownBy(() -> PaymentEventJsonSerializer.formatMoney(new BigDecimal("1.23456")))
				.isInstanceOf(ArithmeticException.class);
	}

	private static Payment payment(
			UUID paymentId,
			BigDecimal amount,
			String currency,
			String provider,
			String providerReference,
			String failureReason,
			PaymentStatus status,
			Instant occurredAt
	) {
		return new Payment(
				paymentId,
				ORDER_ID,
				Money.of(amount, currency),
				status,
				PaymentProvider.of(provider),
				providerReference,
				failureReason,
				occurredAt,
				occurredAt
		);
	}

	private static void assertConformsToSchema(Schema schema, String json) {
		List<Error> errors = schema.validate(
				json,
				InputFormat.JSON,
				context -> context.executionConfig(config -> config.formatAssertionsEnabled(true))
		);
		assertThat(errors).isEmpty();
	}

	private static Schema loadSchema(String classpathResource) {
		String schemaJson = readClasspathResource(classpathResource);
		SchemaRegistry registry = SchemaRegistry.withDefaultDialect(
				SpecificationVersion.DRAFT_2020_12,
				builder -> builder.schemaLoader(loader -> loader.fetchRemoteResources(false))
		);
		Schema schema = registry.getSchema(schemaJson, InputFormat.JSON);
		schema.initializeValidators();
		return schema;
	}

	private static String readClasspathResource(String classpathResource) {
		try (InputStream inputStream = PaymentEventJsonSerializerTest.class.getResourceAsStream(classpathResource)) {
			if (inputStream == null) {
				throw new IllegalStateException("Required classpath resource not found: " + classpathResource);
			}
			return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to read classpath resource: " + classpathResource, ex);
		}
	}

}