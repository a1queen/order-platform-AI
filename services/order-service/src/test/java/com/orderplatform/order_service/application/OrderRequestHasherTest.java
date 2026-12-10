package com.orderplatform.order_service.application;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import com.orderplatform.order_service.domain.Order;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OrderRequestHasherTest {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID OTHER_CUSTOMER_ID = UUID.fromString("99999999-9999-9999-9999-999999999999");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final UUID PRODUCT_C = UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-05-01T12:00:00Z"), ZoneOffset.UTC);

	private final OrderRequestHasher hasher = new OrderRequestHasher();

	@Test
	void buildsExpectedCanonicalPayloadWithSortedItemsAndNormalizedPrices() {
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_B, 3, new BigDecimal("10.50")),
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))
				),
				FIXED_CLOCK
		);

		String canonical = hasher.canonicalPayload(order);

		assertThat(canonical).isEqualTo(
				"{\"customerId\":\"11111111-1111-1111-1111-111111111111\","
						+ "\"currency\":\"EUR\","
						+ "\"items\":["
						+ "{\"productId\":\"22222222-2222-2222-2222-222222222222\",\"quantity\":2,\"unitPrice\":\"10\"},"
						+ "{\"productId\":\"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa\",\"quantity\":3,\"unitPrice\":\"10.5\"}"
						+ "]}"
		);
	}

	@Test
	void produces64LowercaseHexSha256HashMatchingKnownVector() {
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_B, 3, new BigDecimal("10.50")),
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))
				),
				FIXED_CLOCK
		);

		String hash = hasher.hash(order);

		assertThat(hash).matches("^[0-9a-f]{64}$");
		// Independent SHA-256 of the canonical payload asserted above
		assertThat(hash).isEqualTo("4c7b7935128a86caa2e3d3295f6525be98b42e6d9ebe86b2536965e5e87726d4");
	}

	@Test
	void ignoresItemOrderAndDecimalTrailingZeros() {
		Order first = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("10.5000"))
				),
				FIXED_CLOCK
		);
		Order reorderedAndRescaled = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("10.5")),
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.00"))
				),
				Clock.fixed(Instant.parse("2026-06-01T00:00:00Z"), ZoneOffset.UTC)
		);

		assertThat(hasher.hash(reorderedAndRescaled)).isEqualTo(hasher.hash(first));
	}

	@Test
	void changesHashWhenAnyMeaningfulFieldChanges() {
		Order baseline = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		String baseHash = hasher.hash(baseline);

		Order differentCustomer = Order.create(
				OTHER_CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		Order differentCurrency = Order.create(
				CUSTOMER_ID,
				"USD",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		Order differentProduct = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_C, 2, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		Order differentQuantity = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 3, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		Order differentPrice = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.01")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25"))
				),
				FIXED_CLOCK
		);
		Order itemRemoved = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.0"))),
				FIXED_CLOCK
		);
		Order itemAdded = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.0")),
						new Order.ItemSpec(PRODUCT_B, 1, new BigDecimal("5.25")),
						new Order.ItemSpec(PRODUCT_C, 1, new BigDecimal("1.00"))
				),
				FIXED_CLOCK
		);

		assertThat(hasher.hash(differentCustomer)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(differentCurrency)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(differentProduct)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(differentQuantity)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(differentPrice)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(itemRemoved)).isNotEqualTo(baseHash);
		assertThat(hasher.hash(itemAdded)).isNotEqualTo(baseHash);
	}

}
