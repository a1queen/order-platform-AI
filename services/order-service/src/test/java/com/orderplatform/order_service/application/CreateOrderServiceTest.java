package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.OrderStatus;
import com.orderplatform.order_service.domain.OrderValidationException;
import com.orderplatform.order_service.domain.ValidationViolation;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreateOrderServiceTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-05-01T12:00:00Z"), ZoneOffset.UTC);

	private final InMemoryOrderRepository repository = new InMemoryOrderRepository();
	private final OrderRequestHasher hasher = new OrderRequestHasher();
	private final CreateOrderService service = new CreateOrderService(repository, hasher, FIXED_CLOCK);

	@Test
	void createsAndPersistsOrderWithCanonicalRequestHash() {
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
		assertThat(repository.findByIdempotencyKey("idem-key-1"))
				.contains(new StoredOrder(order, hasher.hash(order)));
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
	}

}
