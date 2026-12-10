package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class OrderTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("33333333-3333-3333-3333-333333333333");
	private static final Instant FIXED_INSTANT = Instant.parse("2026-05-01T12:34:56.123456789Z");
	private static final Clock FIXED_CLOCK = Clock.fixed(FIXED_INSTANT, ZoneOffset.UTC);

	@Test
	void createsOrderWithComputedTotalNormalizedScaleAndMicrosecondTimestamp() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.25")),
				new Order.ItemSpec(PRODUCT_B, 3, new BigDecimal("0.3333"))
		);

		Order order = Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK);

		assertThat(order.id()).isNotNull();
		assertThat(order.customerId()).isEqualTo(CUSTOMER_ID);
		assertThat(order.currency()).isEqualTo("EUR");
		assertThat(order.status()).isEqualTo(OrderStatus.CREATED);
		assertThat(order.totalAmount()).isEqualTo(new BigDecimal("21.4999"));
		assertThat(order.totalAmount().scale()).isEqualTo(4);
		assertThat(order.createdAt()).isEqualTo(Instant.parse("2026-05-01T12:34:56.123456Z"));
		assertThat(order.items()).containsExactly(
				new OrderItem(PRODUCT_A, 2, new BigDecimal("10.2500")),
				new OrderItem(PRODUCT_B, 3, new BigDecimal("0.3333"))
		);
		assertThat(order.items().get(0).unitPrice().scale()).isEqualTo(4);
	}

	@Test
	void acceptsMaximumNumeric19Scale4Boundary() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("999999999999999.9999"))
		);

		Order order = Order.create(CUSTOMER_ID, "USD", items, FIXED_CLOCK);

		assertThat(order.totalAmount()).isEqualTo(new BigDecimal("999999999999999.9999"));
	}

	@Test
	void acceptsExactly100Items() {
		List<Order.ItemSpec> items = IntStream.range(0, 100)
				.mapToObj(i -> new Order.ItemSpec(UUID.randomUUID(), 1, new BigDecimal("1.00")))
				.toList();

		Order order = Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK);

		assertThat(order.items()).hasSize(100);
		assertThat(order.totalAmount()).isEqualTo(new BigDecimal("100.0000"));
	}

	@Test
	void rejects101Items() {
		List<Order.ItemSpec> items = IntStream.range(0, 101)
				.mapToObj(i -> new Order.ItemSpec(UUID.randomUUID(), 1, new BigDecimal("1.00")))
				.toList();

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> {
					OrderValidationException validationEx = (OrderValidationException) ex;
					assertThat(validationEx.getViolations())
							.extracting(ValidationViolation::field)
							.containsExactly("items");
				});
	}

	@Test
	void rejectsNullAndEmptyItems() {
		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", null, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items"));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", List.of(), FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items"));
	}

	@Test
	void rejectsNullItemElement() {
		List<Order.ItemSpec> items = Collections.singletonList(null);

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0]"));
	}

	@Test
	void rejectsNullProductId() {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(null, 1, new BigDecimal("10.00")));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0].productId"));
	}

	@Test
	void rejectsNullQuantity() {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, null, new BigDecimal("10.00")));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0].quantity"));
	}

	@Test
	void rejectsNullUnitPrice() {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, null));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0].unitPrice"));
	}

	@Test
	void rejectsNullCustomerId() {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00")));

		assertThatThrownBy(() -> Order.create(null, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("customerId"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "eur", "EU", "EURO", "XYZ", "123", "EUR " })
	void rejectsInvalidCurrency(String currency) {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00")));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, currency, items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("currency"));
	}

	@ParameterizedTest
	@ValueSource(ints = { 0, -1, Integer.MIN_VALUE })
	void rejectsNonPositiveQuantity(int quantity) {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, quantity, new BigDecimal("10.00")));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0].quantity"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "0", "0.0000", "-0.01", "-100" })
	void rejectsNonPositiveUnitPrice(String price) {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal(price)));

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[0].unitPrice"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "10.12345", "10.00000", "0.00001", "1E-5", "1E-1000000000" })
	void rejectsUnitPriceWithScaleGreaterThanFour(String price) {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal(price)));

		assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
				assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
						.isInstanceOf(OrderValidationException.class)
						.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
								.extracting(ValidationViolation::field)
								.containsExactly("items[0].unitPrice")));
	}

	@ParameterizedTest
	@ValueSource(strings = { "1000000000000000", "1000000000000000.0000", "1E+1000000000", "1E+2147483647" })
	void rejectsUnitPriceExceedingNumeric19Scale4WithoutMemoryBlowUp(String price) {
		BigDecimal hugePrice = new BigDecimal(price);
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, hugePrice));

		assertTimeoutPreemptively(Duration.ofSeconds(5), () ->
				assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
						.isInstanceOf(OrderValidationException.class)
						.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
								.extracting(ValidationViolation::field)
								.containsExactly("items[0].unitPrice")));
	}

	@Test
	void rejectsDuplicateProductIdsWithoutMerging() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00")),
				new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))
		);

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items[1].productId"));
	}

	@Test
	void rejectsTotalAmountOverflowFromSingleItemMultiplication() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("999999999999999.9999"))
		);

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items"));
	}

	@Test
	void rejectsTotalAmountOverflowAcrossMultipleItems() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("600000000000000.0000")),
				new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("400000000000000.0000"))
		);

		assertThatThrownBy(() -> Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactly("items"));
	}

	@Test
	void collectsMultipleViolationsTogether() {
		List<Order.ItemSpec> items = List.of(
				new Order.ItemSpec(PRODUCT_A, 0, new BigDecimal("10.12345")),
				new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("5.00"))
		);

		assertThatThrownBy(() -> Order.create(null, "eur", items, FIXED_CLOCK))
				.isInstanceOf(OrderValidationException.class)
				.satisfies(ex -> assertThat(((OrderValidationException) ex).getViolations())
						.extracting(ValidationViolation::field)
						.containsExactlyInAnyOrder(
								"customerId",
								"currency",
								"items[0].quantity",
								"items[0].unitPrice",
								"items[1].productId"
						));
	}

	@Test
	void acceptsValidExponentNotationWithinBounds() {
		List<Order.ItemSpec> items = List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("1E+5")));

		Order order = Order.create(CUSTOMER_ID, "EUR", items, FIXED_CLOCK);

		assertThat(order.totalAmount()).isEqualTo(new BigDecimal("100000.0000"));
	}

}
