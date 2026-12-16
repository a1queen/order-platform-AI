package com.orderplatform.order_service.application;

import java.util.UUID;
import java.util.stream.IntStream;

import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderListQueryTest {

	@ParameterizedTest
	@MethodSource("validLimits")
	void acceptsInclusiveLimitBounds(int limit) {
		assertThatCode(() -> new OrderListQuery(null, null, limit, null)).doesNotThrowAnyException();
	}

	@ParameterizedTest
	@MethodSource("invalidLimits")
	void rejectsLimitsOutsideInclusiveBounds(int limit) {
		assertThatThrownBy(() -> new OrderListQuery(null, null, limit, null))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessage("limit must be between 1 and 100");
	}

	@Test
	void storesOptionalFiltersAndCursor() {
		UUID customerId = UUID.randomUUID();
		OrderCursor cursor = new OrderCursor(java.time.Instant.EPOCH, UUID.randomUUID());

		OrderListQuery query = new OrderListQuery(customerId, OrderStatus.PAID, 20, cursor);

		assertThat(query.customerId()).isEqualTo(customerId);
		assertThat(query.status()).isEqualTo(OrderStatus.PAID);
		assertThat(query.cursor()).isEqualTo(cursor);
	}

	private static IntStream validLimits() {
		return IntStream.of(OrderListQuery.MIN_LIMIT, OrderListQuery.MAX_LIMIT);
	}

	private static IntStream invalidLimits() {
		return IntStream.of(OrderListQuery.MIN_LIMIT - 1, OrderListQuery.MAX_LIMIT + 1);
	}

}