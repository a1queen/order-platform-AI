package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderStatus;
import com.orderplatform.order_service.domain.OrderValidationException;
import com.orderplatform.order_service.domain.ValidationViolation;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreateOrderServiceTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-05-01T12:00:00Z"), ZoneOffset.UTC);

	private final InMemoryOrderRepository repository = new InMemoryOrderRepository();
	private final OrderRequestHasher hasher = new OrderRequestHasher();
	private final CreateOrderService service = new CreateOrderService(repository, hasher, FIXED_CLOCK);

	@Test
	void createsAndPersistsOrderWithCanonicalRequestHashAndOrderCreatedEvent() {
		CreateOrderCommand command = new CreateOrderCommand(
				"idem-key-1",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 2, new BigDecimal("12.50")))
		);

		CreateOrderResult result = service.create(command);

		assertThat(result).isInstanceOf(CreateOrderResult.Created.class);
		var order = result.order();
		assertThat(order.customerId()).isEqualTo(CUSTOMER_ID);
		assertThat(order.currency()).isEqualTo("EUR");
		assertThat(order.status()).isEqualTo(OrderStatus.CREATED);
		assertThat(order.totalAmount()).isEqualTo(new BigDecimal("25.0000"));
		assertThat(repository.size()).isEqualTo(1);
		assertThat(repository.insertCount()).isEqualTo(1);
		assertThat(repository.findByIdempotencyKey("idem-key-1"))
				.contains(new StoredOrder(order, hasher.hash(order)));

		assertThat(repository.outboxEvents()).hasSize(1);
		OrderCreatedEvent event = repository.outboxEvents().getFirst();
		assertThat(event.eventId()).isNotNull();
		assertThat(event.eventType()).isEqualTo(OrderCreatedEvent.EVENT_TYPE);
		assertThat(event.schemaVersion()).isEqualTo(OrderCreatedEvent.SCHEMA_VERSION);
		assertThat(event.occurredAt()).isEqualTo(order.createdAt());
		assertThat(event.aggregateType()).isEqualTo(OrderCreatedEvent.AGGREGATE_TYPE);
		assertThat(event.aggregateId()).isEqualTo(order.id());
		assertThat(event.payload().orderId()).isEqualTo(order.id());
		assertThat(event.payload().customerId()).isEqualTo(CUSTOMER_ID);
		assertThat(event.payload().currency()).isEqualTo("EUR");
		assertThat(event.payload().totalAmount()).isEqualTo(new BigDecimal("25.0000"));
		assertThat(event.payload().status()).isEqualTo(OrderStatus.CREATED);
		assertThat(event.payload().items()).containsExactly(
				new OrderCreatedEvent.Item(PRODUCT_A, 2, new BigDecimal("12.5000"))
		);
	}

	@Test
	void replaysExistingOrderWithoutSecondInsertWhenCanonicalPayloadMatches() {
		CreateOrderCommand first = new CreateOrderCommand(
				"idem-replay",
				CUSTOMER_ID,
				"EUR",
				List.of(
						new CreateOrderCommand.Item(PRODUCT_B, 3, new BigDecimal("10.50")),
						new CreateOrderCommand.Item(PRODUCT_A, 2, new BigDecimal("10.00"))
				)
		);
		CreateOrderCommand reorderedAndRescaled = new CreateOrderCommand(
				"idem-replay",
				CUSTOMER_ID,
				"EUR",
				List.of(
						new CreateOrderCommand.Item(PRODUCT_A, 2, new BigDecimal("10.0")),
						new CreateOrderCommand.Item(PRODUCT_B, 3, new BigDecimal("10.5000"))
				)
		);

		CreateOrderResult created = service.create(first);
		CreateOrderResult replayed = service.create(reorderedAndRescaled);

		assertThat(created).isInstanceOf(CreateOrderResult.Created.class);
		assertThat(replayed).isInstanceOf(CreateOrderResult.Replayed.class);
		assertThat(replayed.order()).isEqualTo(created.order());
		assertThat(repository.size()).isEqualTo(1);
		assertThat(repository.insertCount()).isEqualTo(1);
		assertThat(repository.outboxEvents()).hasSize(1);
	}

	@Test
	void throwsIdempotencyKeyConflictWhenSameKeyIsReusedWithDifferentPayload() {
		CreateOrderCommand first = new CreateOrderCommand(
				"idem-conflict",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 2, new BigDecimal("10.00")))
		);
		CreateOrderCommand differentQuantity = new CreateOrderCommand(
				"idem-conflict",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 3, new BigDecimal("10.00")))
		);

		CreateOrderResult created = service.create(first);

		assertThatThrownBy(() -> service.create(differentQuantity))
				.isInstanceOf(IdempotencyKeyConflictException.class)
				.satisfies(ex -> assertThat(((IdempotencyKeyConflictException) ex).getIdempotencyKey())
						.isEqualTo("idem-conflict"));

		assertThat(repository.size()).isEqualTo(1);
		assertThat(repository.insertCount()).isEqualTo(1);
		assertThat(repository.outboxEvents()).hasSize(1);
		assertThat(repository.findById(created.order().id())).contains(created.order());
	}

	@Test
	void resolvesLostRaceToReplayedWhenConcurrentWinnerSavedSameCanonicalPayload() {
		Order winningOrder = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))),
				Clock.fixed(Instant.parse("2026-05-01T11:59:59Z"), ZoneOffset.UTC)
		);
		repository.onNextInsert((key, repo) -> repo.putDirectly(winningOrder, key, hasher.hash(winningOrder)));

		CreateOrderCommand losingCommandWithSamePayload = new CreateOrderCommand(
				"idem-race-same",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 2, new BigDecimal("10.0")))
		);

		CreateOrderResult result = service.create(losingCommandWithSamePayload);

		assertThat(result).isInstanceOf(CreateOrderResult.Replayed.class);
		assertThat(result.order()).isEqualTo(winningOrder);
		assertThat(repository.size()).isEqualTo(1);
		assertThat(repository.outboxEvents()).isEmpty();
	}

	@Test
	void resolvesLostRaceToConflictWhenConcurrentWinnerSavedDifferentPayload() {
		Order winningOrder = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))),
				FIXED_CLOCK
		);
		repository.onNextInsert((key, repo) -> repo.putDirectly(winningOrder, key, hasher.hash(winningOrder)));

		CreateOrderCommand losingCommandWithDifferentPayload = new CreateOrderCommand(
				"idem-race-diff",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 5, new BigDecimal("10.00")))
		);

		assertThatThrownBy(() -> service.create(losingCommandWithDifferentPayload))
				.isInstanceOf(IdempotencyKeyConflictException.class)
				.satisfies(ex -> assertThat(((IdempotencyKeyConflictException) ex).getIdempotencyKey())
						.isEqualTo("idem-race-diff"));

		assertThat(repository.size()).isEqualTo(1);
		assertThat(repository.outboxEvents()).isEmpty();
		assertThat(repository.findById(winningOrder.id())).contains(winningOrder);
	}

	@Test
	void validatesBeforeIdempotencyLookupEvenWhenKeyAlreadyExists() {
		CreateOrderCommand valid = new CreateOrderCommand(
				"idem-validate-first",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 1, new BigDecimal("10.00")))
		);
		service.create(valid);
		int interactionsAfterFirstCreate = repository.interactionCount();

		CreateOrderCommand invalidWithExistingKey = new CreateOrderCommand(
				"idem-validate-first",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 0, new BigDecimal("10.00")))
		);

		assertThatThrownBy(() -> service.create(invalidWithExistingKey))
				.isInstanceOf(OrderValidationException.class);

		assertThat(repository.interactionCount()).isEqualTo(interactionsAfterFirstCreate);
		assertThat(repository.outboxEvents()).hasSize(1);
	}

	@Test
	void rejectsInvalidCommandBeforeTouchingRepository() {
		String tooLongKey = "k".repeat(129);
		CreateOrderCommand invalid = new CreateOrderCommand(
				tooLongKey,
				CUSTOMER_ID,
				"eur",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 0, new BigDecimal("10.00")))
		);

		assertThatThrownBy(() -> service.create(invalid))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactlyInAnyOrder("Idempotency-Key", "currency", "items[0].quantity"));

		assertThat(repository.interactionCount()).isZero();
		assertThat(repository.outboxEvents()).isEmpty();
	}

	@Test
	void rejectsBlankIdempotencyKeyBeforeTouchingRepository() {
		CreateOrderCommand blankKeyCommand = new CreateOrderCommand(
				"   ",
				CUSTOMER_ID,
				"EUR",
				List.of(new CreateOrderCommand.Item(PRODUCT_A, 1, new BigDecimal("10.00")))
		);

		assertThatThrownBy(() -> service.create(blankKeyCommand))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("Idempotency-Key"));

		assertThat(repository.interactionCount()).isZero();
		assertThat(repository.outboxEvents()).isEmpty();
	}

	@Test
	void rejectsNullItemElementBeforeTouchingRepository() {
		CreateOrderCommand nullItemCommand = new CreateOrderCommand(
				"idem-null-item",
				CUSTOMER_ID,
				"EUR",
				Collections.singletonList(null)
		);

		assertThatThrownBy(() -> service.create(nullItemCommand))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0]"));

		assertThat(repository.interactionCount()).isZero();
		assertThat(repository.outboxEvents()).isEmpty();
	}

}
