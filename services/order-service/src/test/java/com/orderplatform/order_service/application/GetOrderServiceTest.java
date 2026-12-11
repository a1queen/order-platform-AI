package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.domain.Order;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GetOrderServiceTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-05-01T12:00:00Z"), ZoneOffset.UTC);

	private final InMemoryOrderRepository repository = new InMemoryOrderRepository();
	private final GetOrderService service = new GetOrderService(repository);

	@Test
	void returnsOrderWhenPresentInRepository() {
		Order stored = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("19.99"))),
				FIXED_CLOCK
		);
		repository.insert(stored, "idem-get-1", "hash-1", OrderCreatedEvent.from(UUID.randomUUID(), stored));

		Order found = service.getById(stored.id());

		assertThat(found).isEqualTo(stored);
	}

	@Test
	void throwsOrderNotFoundExceptionWhenOrderDoesNotExist() {
		UUID missingId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");

		assertThatThrownBy(() -> service.getById(missingId))
				.isInstanceOf(OrderNotFoundException.class)
				.satisfies(ex -> assertThat(((OrderNotFoundException) ex).getOrderId()).isEqualTo(missingId));
	}

	@Test
	void rejectsNullOrderId() {
		assertThatThrownBy(() -> service.getById(null))
				.isInstanceOf(NullPointerException.class);
	}

}
