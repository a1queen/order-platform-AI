package com.orderplatform.order_service.infrastructure.persistence;

import com.orderplatform.order_service.TestcontainersConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class JdbcOrderQueryPlanIT {

	private static final int SEEDED_ORDER_COUNT = 20_000;
	private static final String CURSOR_BOUNDARY = "(created_at, id) < (TIMESTAMPTZ '2026-01-01 00:00:00+00', 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)";

	@Autowired
	private JdbcClient jdbcClient;

	@BeforeEach
	void truncateTables() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
	}

	@Test
	void usesEachV6ListingIndexForItsSupportedQueryShape() {
		seedOrdersForQueryPlanAnalysis();
		jdbcClient.sql("ANALYZE orders").update();

		assertUsesIndex(
				"SELECT id FROM orders WHERE " + CURSOR_BOUNDARY + " ORDER BY created_at DESC, id DESC LIMIT 50",
				"idx_orders_listing_created_at_id"
		);
		assertUsesIndex(
				"SELECT id FROM orders WHERE customer_id = md5('customer-42')::uuid AND " + CURSOR_BOUNDARY
						+ " ORDER BY created_at DESC, id DESC LIMIT 50",
				"idx_orders_listing_customer_created_at_id"
		);
		assertUsesIndex(
				"SELECT id FROM orders WHERE status = 'PAID' AND " + CURSOR_BOUNDARY
						+ " ORDER BY created_at DESC, id DESC LIMIT 50",
				"idx_orders_listing_status_created_at_id"
		);
		assertUsesIndex(
				"SELECT id FROM orders WHERE customer_id = md5('customer-42')::uuid AND status = 'PAID' AND "
						+ CURSOR_BOUNDARY + " ORDER BY created_at DESC, id DESC LIMIT 50",
				"idx_orders_listing_customer_status_created_at_id"
		);
	}

	private void assertUsesIndex(String query, String expectedIndex) {
		String plan = jdbcClient.sql("EXPLAIN (FORMAT JSON) " + query)
				.query((rs, _) -> rs.getString(1))
				.single();
		assertThat(plan).contains(expectedIndex).doesNotContain("Seq Scan");
	}

	private void seedOrdersForQueryPlanAnalysis() {
		jdbcClient.sql("""
				INSERT INTO orders (
					id, customer_id, currency, status, total_amount, idempotency_key, request_hash, created_at, updated_at
				)
				SELECT md5('listing-order-' || generated.id)::uuid,
				       md5('customer-' || (generated.id % 100))::uuid,
				       'USD',
				       CASE
				           WHEN generated.id % 1000 = 0 THEN 'PAID'
				           WHEN generated.id % 2 = 0 THEN 'CREATED'
				           ELSE 'PAYMENT_FAILED'
				       END,
				       1.0000,
				       'listing-plan-' || generated.id,
				       repeat('a', 64),
				       TIMESTAMPTZ '2026-01-01 00:00:00+00' - generated.id * INTERVAL '1 microsecond',
				       TIMESTAMPTZ '2026-01-01 00:00:00+00' - generated.id * INTERVAL '1 microsecond'
				FROM generate_series(1, :orderCount) AS generated(id)
				""")
				.param("orderCount", SEEDED_ORDER_COUNT)
				.update();
	}

}