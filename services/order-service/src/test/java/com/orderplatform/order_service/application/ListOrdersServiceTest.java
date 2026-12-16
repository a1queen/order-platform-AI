package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ListOrdersServiceTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-06-01T12:00:00Z"), ZoneOffset.UTC);

	@Test
	void derivesContinuationCursorFromLastOrderOnlyWhenMoreResultsExist() {
		Order first = createOrder();
		Order last = createOrder();
		OrderListQuery query = new OrderListQuery(CUSTOMER_ID, OrderStatus.CREATED, 1, null);
		OrderPage returnedPage = new OrderPage(List.of(first, last), true);
		AtomicReference<OrderListQuery> receivedQuery = new AtomicReference<>();
		ListOrdersService service = new ListOrdersService(received -> {
			receivedQuery.set(received);
			return returnedPage;
		});

		OrderPage result = service.listOrders(query);

		assertThat(receivedQuery.get()).isSameAs(query);
		assertThat(result).isSameAs(returnedPage);
		assertThat(result.nextCursor()).isEqualTo(new OrderCursor(last.createdAt(), last.id()));
	}

	@Test
	void returnsNoContinuationCursorOnFinalPage() {
		OrderPage returnedPage = new OrderPage(List.of(createOrder()), false);
		ListOrdersService service = new ListOrdersService(query -> returnedPage);

		assertThat(service.listOrders(new OrderListQuery(null, null, 20, null)).nextCursor()).isNull();
	}

	private static Order createOrder() {
		return Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_ID, 1, new BigDecimal("1.00"))),
				FIXED_CLOCK
		);
	}

}