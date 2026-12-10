package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.application.OrderRequestHasher;
import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderItem;
import com.orderplatform.order_service.domain.OrderStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class JpaOrderRepositoryAdapterIT {

	private static final UUID CUSTOMER_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
	private static final UUID PRODUCT_A = UUID.fromString("22222222-2222-2222-2222-222222222222");
	private static final UUID PRODUCT_B = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
	private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-05-01T12:34:56.123456789Z"), ZoneOffset.UTC);

	private final OrderRequestHasher hasher = new OrderRequestHasher();

	@Autowired
	private OrderRepository orderRepository;

	@Autowired
	private JdbcClient jdbcClient;

	@BeforeEach
	void cleanDatabase() {
		jdbcClient.sql("TRUNCATE TABLE order_items, orders").update();
	}

	@Test
	void insertsAndLoadsOrderByIdPreservingAllFieldsAndItemOrder() {
		Order order = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_B, 3, new BigDecimal("0.3333")),
						new Order.ItemSpec(PRODUCT_A, 2, new BigDecimal("10.25"))
				),
				FIXED_CLOCK
		);
		String hash = hasher.hash(order);

		orderRepository.insert(order, "idem-key-1", hash);

		Optional<Order> loaded = orderRepository.findById(order.id());
		assertThat(loaded).contains(order);
		assertThat(loaded.get().items()).containsExactly(
				new OrderItem(PRODUCT_B, 3, new BigDecimal("0.3333")),
				new OrderItem(PRODUCT_A, 2, new BigDecimal("10.2500"))
		);
		assertThat(loaded.get().totalAmount()).isEqualTo(new BigDecimal("21.4999"));
		assertThat(loaded.get().createdAt()).isEqualTo(Instant.parse("2026-05-01T12:34:56.123456Z"));

		Integer orderCount = jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single();
		Integer itemCount = jdbcClient.sql("SELECT COUNT(*) FROM order_items WHERE order_id = ?")
				.param(order.id())
				.query(Integer.class)
				.single();
		List<UUID> persistedProductOrder = jdbcClient.sql(
						"SELECT product_id FROM order_items WHERE order_id = ? ORDER BY line_number")
				.param(order.id())
				.query(UUID.class)
				.list();

		assertThat(orderCount).isEqualTo(1);
		assertThat(itemCount).isEqualTo(2);
		assertThat(persistedProductOrder).containsExactly(PRODUCT_B, PRODUCT_A);
	}

	@Test
	void findsOrderAndRequestHashByIdempotencyKeyAndReturnsEmptyWhenMissing() {
		Order order = Order.create(
				CUSTOMER_ID,
				"USD",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("99.95"))),
				FIXED_CLOCK
		);
		String hash = hasher.hash(order);

		orderRepository.insert(order, "idem-key-lookup", hash);

		Optional<StoredOrder> found = orderRepository.findByIdempotencyKey("idem-key-lookup");
		assertThat(found).contains(new StoredOrder(order, hash));
		assertThat(orderRepository.findByIdempotencyKey("missing-key")).isEmpty();
		assertThat(orderRepository.findById(UUID.randomUUID())).isEmpty();
	}

	@Test
	void translatesDuplicateIdempotencyKeyConstraintViolation() {
		Order first = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00"))),
				FIXED_CLOCK
		);
		Order second = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_B, 2, new BigDecimal("25.00"))),
				FIXED_CLOCK
		);
		String firstHash = hasher.hash(first);
		String secondHash = hasher.hash(second);

		orderRepository.insert(first, "idem-key-dup", firstHash);

		assertThatThrownBy(() -> orderRepository.insert(second, "idem-key-dup", secondHash))
				.isInstanceOf(DuplicateIdempotencyKeyException.class)
				.satisfies(ex -> assertThat(((DuplicateIdempotencyKeyException) ex).getIdempotencyKey())
						.isEqualTo("idem-key-dup"));

		Integer orderCount = jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single();
		assertThat(orderCount).isEqualTo(1);
		assertThat(orderRepository.findByIdempotencyKey("idem-key-dup"))
				.contains(new StoredOrder(first, firstHash));
	}

	@Test
	void doesNotMisclassifyOtherConstraintViolationsAsDuplicateIdempotencyKey() {
		Order first = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00"))),
				FIXED_CLOCK
		);
		Order samePrimaryKeyDifferentIdempotencyKey = Order.restore(
				first.id(),
				CUSTOMER_ID,
				"EUR",
				OrderStatus.CREATED,
				new BigDecimal("10.0000"),
				first.createdAt(),
				first.items()
		);
		String hash = hasher.hash(first);

		orderRepository.insert(first, "idem-key-pk-1", hash);

		assertThatThrownBy(() -> orderRepository.insert(samePrimaryKeyDifferentIdempotencyKey, "idem-key-pk-2", hash))
				.isInstanceOf(DataIntegrityViolationException.class)
				.isNotInstanceOf(DuplicateIdempotencyKeyException.class);
	}

}
