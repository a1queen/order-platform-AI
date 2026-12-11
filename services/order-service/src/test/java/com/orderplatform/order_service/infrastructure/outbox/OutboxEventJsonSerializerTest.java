package com.orderplatform.order_service.infrastructure.outbox;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.domain.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class OutboxEventJsonSerializerTest {

	private static final UUID EVENT_ID = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("33333333-3333-3333-3333-333333333333");

	private static final Schema ORDER_CREATED_V1_SCHEMA = loadOrderCreatedV1Schema();

	private final JsonMapper jsonMapper = JsonMapper.builder().build();
	private final OutboxEventJsonSerializer serializer = new OutboxEventJsonSerializer(jsonMapper);

	public static void assertConformsToOrderCreatedV1Schema(String json) {
		assertThat(validateAgainstOrderCreatedV1Schema(json)).isEmpty();
	}

	private static Schema loadOrderCreatedV1Schema() {
		try {
			Path relativeFromService = Path.of("..", "..", "contracts", "events", "order-created.v1.schema.json");
			Path relativeFromRepoRoot = Path.of("contracts", "events", "order-created.v1.schema.json");
			Path schemaPath = Files.exists(relativeFromService) ? relativeFromService : relativeFromRepoRoot;
			assertThat(schemaPath)
					.as("order-created.v1.schema.json must exist under contracts/events/")
					.exists();

			String schemaContent = Files.readString(schemaPath);
			SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
			Schema schema = registry.getSchema(schemaContent, InputFormat.JSON);
			schema.initializeValidators();
			return schema;
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to load order-created.v1.schema.json", ex);
		}
	}

	private static List<Error> validateAgainstOrderCreatedV1Schema(String json) {
		return ORDER_CREATED_V1_SCHEMA.validate(
				json,
				InputFormat.JSON,
				ctx -> ctx.executionConfig(cfg -> cfg.formatAssertionsEnabled(true))
		);
	}

	@Test
	void serializesOrderCreatedEventMatchingEnvelopeFieldsMoneyStringsAndJsonSchema() {
		Clock fixedClock = Clock.fixed(Instant.parse("2026-05-01T12:34:56.123456789Z"), ZoneOffset.UTC);
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_B, 3, new BigDecimal("0.3333")),
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.25"))
				),
				fixedClock
		);
		OrderCreatedEvent event = OrderCreatedEvent.from(EVENT_ID, order);

		String json = serializer.serialize(event);

		assertConformsToOrderCreatedV1Schema(json);

		JsonNode root = jsonMapper.readTree(json);
		assertThat(root.get("eventId").asString()).isEqualTo(EVENT_ID.toString());
		assertThat(root.get("eventType").asString()).isEqualTo("order.created");
		assertThat(root.get("schemaVersion").isInt()).isTrue();
		assertThat(root.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(root.get("occurredAt").asString()).isEqualTo("2026-05-01T12:34:56.123456Z");
		assertThat(Instant.parse(root.get("occurredAt").asString())).isEqualTo(order.createdAt());
		assertThat(root.get("aggregateId").asString()).isEqualTo(order.id().toString());

		JsonNode payload = root.get("payload");
		assertThat(payload.get("orderId").asString()).isEqualTo(order.id().toString());
		assertThat(payload.get("customerId").asString()).isEqualTo(CUSTOMER_ID.toString());
		assertThat(payload.get("currency").asString()).isEqualTo("EUR");
		assertThat(payload.get("totalAmount").isString()).isTrue();
		assertThat(payload.get("totalAmount").asString()).isEqualTo("21.4999");
		assertThat(payload.get("status").asString()).isEqualTo("CREATED");

		JsonNode items = payload.get("items");
		assertThat(items.isArray()).isTrue();
		assertThat(items.size()).isEqualTo(2);
		assertThat(items.get(0).get("productId").asString()).isEqualTo(PRODUCT_B.toString());
		assertThat(items.get(0).get("quantity").isInt()).isTrue();
		assertThat(items.get(0).get("quantity").asInt()).isEqualTo(3);
		assertThat(items.get(0).get("unitPrice").isString()).isTrue();
		assertThat(items.get(0).get("unitPrice").asString()).isEqualTo("0.3333");

		assertThat(items.get(1).get("productId").asString()).isEqualTo(PRODUCT_A.toString());
		assertThat(items.get(1).get("quantity").asInt()).isEqualTo(2);
		assertThat(items.get(1).get("unitPrice").isString()).isTrue();
		assertThat(items.get(1).get("unitPrice").asString()).isEqualTo("10.2500");
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"2026-05-01T12:00:00Z",
			"2026-05-01T12:00:00.5Z",
			"2026-05-01T12:00:00.123Z",
			"2026-05-01T12:00:00.000001Z"
	})
	void formatsOccurredAtWithFixedSixDigitMicrosecondFractionEvenForTrailingZeros(String instantText) {
		Clock clock = Clock.fixed(Instant.parse(instantText), ZoneOffset.UTC);
		Order order = Order.create(
				CUSTOMER_ID,
				"USD",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("15.00"))),
				clock
		);
		OrderCreatedEvent event = OrderCreatedEvent.from(EVENT_ID, order);

		String json = serializer.serialize(event);

		assertConformsToOrderCreatedV1Schema(json);
		JsonNode root = jsonMapper.readTree(json);
		String occurredAt = root.get("occurredAt").asString();
		assertThat(occurredAt).matches("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{6}Z$");
		assertThat(Instant.parse(occurredAt)).isEqualTo(order.createdAt());
	}

	@ParameterizedTest(name = "{0}")
	@MethodSource("invalidSchemaMutations")
	void schemaRejectsNonConformantEnvelopeAndPayloadMutations(
			String scenario,
			Consumer<ObjectNode> mutator
	) {
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))),
				Clock.fixed(Instant.parse("2026-05-01T12:00:00.000000Z"), ZoneOffset.UTC)
		);
		String validJson = serializer.serialize(OrderCreatedEvent.from(EVENT_ID, order));
		ObjectNode mutated = (ObjectNode) jsonMapper.readTree(validJson);
		mutator.accept(mutated);

		List<Error> errors = validateAgainstOrderCreatedV1Schema(jsonMapper.writeValueAsString(mutated));

		assertThat(errors)
				.as("Expected schema violation for scenario: %s", scenario)
				.isNotEmpty();
	}

	static Stream<Arguments> invalidSchemaMutations() {
		return Stream.of(
				Arguments.of("occurredAt without fractional digits",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:00:00Z")),
				Arguments.of("occurredAt with 3 fractional digits",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:00:00.123Z")),
				Arguments.of("occurredAt with 9 fractional digits",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:00:00.123456789Z")),
				Arguments.of("occurredAt with numeric offset instead of Z",
						(Consumer<ObjectNode>) root -> root.put("occurredAt", "2026-05-01T12:00:00.123456+00:00")),
				Arguments.of("wrong eventType",
						(Consumer<ObjectNode>) root -> root.put("eventType", "order.updated")),
				Arguments.of("wrong schemaVersion",
						(Consumer<ObjectNode>) root -> root.put("schemaVersion", 2)),
				Arguments.of("invalid eventId UUID",
						(Consumer<ObjectNode>) root -> root.put("eventId", "not-a-uuid")),
				Arguments.of("unexpected envelope field",
						(Consumer<ObjectNode>) root -> root.put("extra", "forbidden")),
				Arguments.of("missing payload",
						(Consumer<ObjectNode>) root -> root.remove("payload")),
				Arguments.of("zero totalAmount string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", "0.0000")),
				Arguments.of("2-decimal totalAmount string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", "20.00")),
				Arguments.of("numeric totalAmount instead of string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("totalAmount", 20.0000)),
				Arguments.of("zero unitPrice string",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("unitPrice", "0.0000")),
				Arguments.of("lowercase currency",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("currency", "eur")),
				Arguments.of("zero item quantity",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload").get("items").get(0))
								.put("quantity", 0)),
				Arguments.of("empty items array",
						(Consumer<ObjectNode>) root -> ((ArrayNode) root.get("payload").get("items")).removeAll()),
				Arguments.of("unexpected payload field",
						(Consumer<ObjectNode>) root -> ((ObjectNode) root.get("payload")).put("unexpected", true))
		);
	}

	@Test
	void orderCreatedEventRejectsNullArgumentsAndPreservesAggregateMetadata() {
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("9.99"))),
				Clock.fixed(Instant.parse("2026-05-01T08:15:30.654321Z"), ZoneOffset.UTC)
		);

		OrderCreatedEvent event = OrderCreatedEvent.from(EVENT_ID, order);

		assertThat(event.eventId()).isEqualTo(EVENT_ID);
		assertThat(event.eventType()).isEqualTo(OrderCreatedEvent.EVENT_TYPE);
		assertThat(event.schemaVersion()).isEqualTo(OrderCreatedEvent.SCHEMA_VERSION);
		assertThat(event.aggregateType()).isEqualTo(OrderCreatedEvent.AGGREGATE_TYPE);
		assertThat(event.aggregateId()).isEqualTo(order.id());
		assertThat(event.occurredAt()).isEqualTo(order.createdAt());

		assertThatThrownBy(() -> OrderCreatedEvent.from(null, order))
				.isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> OrderCreatedEvent.from(EVENT_ID, null))
				.isInstanceOf(NullPointerException.class);
		assertThatThrownBy(() -> serializer.serialize(null))
				.isInstanceOf(NullPointerException.class);
	}

}
