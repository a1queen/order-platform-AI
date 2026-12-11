package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.orderplatform.order_service.TestcontainersConfiguration;
import com.orderplatform.order_service.application.OrderRequestHasher;
import com.orderplatform.order_service.application.event.OrderCreatedEvent;
import com.orderplatform.order_service.application.port.DuplicateIdempotencyKeyException;
import com.orderplatform.order_service.application.port.OrderRepository;
import com.orderplatform.order_service.application.port.StoredOrder;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderItem;
import com.orderplatform.order_service.domain.OrderStatus;
import com.orderplatform.order_service.infrastructure.outbox.OutboxEventJsonSerializerTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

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
	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Autowired
	private OrderRepository orderRepository;

	@Autowired
	private JdbcClient jdbcClient;

	@BeforeEach
	void cleanDatabase() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
	}

	@Test
	void insertsAndLoadsOrderByIdPreservingAllFieldsItemOrderAndPendingOutboxRow() {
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
		UUID eventId = UUID.randomUUID();
		OrderCreatedEvent event = OrderCreatedEvent.from(eventId, order);

		orderRepository.insert(order, "idem-key-1", hash, event);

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

		Integer outboxCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single();
		assertThat(outboxCount).isEqualTo(1);

		Map<String, Object> outboxRow = jdbcClient.sql("""
				SELECT id, aggregate_type, aggregate_id, event_type, schema_version,
				       status, retry_count, next_attempt_at, created_at, published_at, last_error,
				       payload::text AS payload_json
				FROM outbox_events
				WHERE id = ?
				""")
				.param(eventId)
				.query()
				.singleRow();

		assertThat(outboxRow.get("id")).isEqualTo(eventId);
		assertThat(outboxRow.get("aggregate_type")).isEqualTo("Order");
		assertThat(outboxRow.get("aggregate_id")).isEqualTo(order.id());
		assertThat(outboxRow.get("event_type")).isEqualTo("order.created");
		assertThat(outboxRow.get("schema_version")).isEqualTo(1);
		assertThat(outboxRow.get("status")).isEqualTo("PENDING");
		assertThat(outboxRow.get("retry_count")).isEqualTo(0);
		assertThat(outboxRow.get("next_attempt_at")).isNotNull();
		assertThat(outboxRow.get("created_at")).isNotNull();
		assertThat(outboxRow.get("published_at")).isNull();
		assertThat(outboxRow.get("last_error")).isNull();

		String payloadJson = (String) outboxRow.get("payload_json");
		OutboxEventJsonSerializerTest.assertConformsToOrderCreatedV1Schema(payloadJson);

		JsonNode envelope = jsonMapper.readTree(payloadJson);
		assertThat(envelope.get("eventId").asString()).isEqualTo(eventId.toString());
		assertThat(envelope.get("eventType").asString()).isEqualTo("order.created");
		assertThat(envelope.get("schemaVersion").asInt()).isEqualTo(1);
		assertThat(envelope.get("occurredAt").asString()).isEqualTo("2026-05-01T12:34:56.123456Z");
		assertThat(envelope.get("aggregateId").asString()).isEqualTo(order.id().toString());
		assertThat(envelope.get("payload").get("orderId").asString()).isEqualTo(order.id().toString());
		assertThat(envelope.get("payload").get("totalAmount").asString()).isEqualTo("21.4999");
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

		orderRepository.insert(order, "idem-key-lookup", hash, OrderCreatedEvent.from(UUID.randomUUID(), order));

		Optional<StoredOrder> found = orderRepository.findByIdempotencyKey("idem-key-lookup");
		assertThat(found).contains(new StoredOrder(order, hash));
		assertThat(orderRepository.findByIdempotencyKey("missing-key")).isEmpty();
		assertThat(orderRepository.findById(UUID.randomUUID())).isEmpty();
	}

	@Test
	void translatesDuplicateIdempotencyKeyConstraintViolationWithoutWritingSecondOutboxRow() {
		Order first = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("10.00"))),
				FIXED_CLOCK
		);
		Order second = Order.create(
				CUSTOMER_ID,
				"EUR",
				List.of(
						new Order.ItemSpec(PRODUCT_A, 1, new BigDecimal("15.00")),
						new Order.ItemSpec(PRODUCT_B, 2, new BigDecimal("25.00"))
				),
				FIXED_CLOCK
		);
		String firstHash = hasher.hash(first);
		String secondHash = hasher.hash(second);

		orderRepository.insert(first, "idem-key-dup", firstHash, OrderCreatedEvent.from(UUID.randomUUID(), first));

		assertThatThrownBy(() -> orderRepository.insert(
				second,
				"idem-key-dup",
				secondHash,
				OrderCreatedEvent.from(UUID.randomUUID(), second)
		))
				.isInstanceOf(DuplicateIdempotencyKeyException.class)
				.satisfies(ex -> assertThat(((DuplicateIdempotencyKeyException) ex).getIdempotencyKey())
						.isEqualTo("idem-key-dup"));

		Integer orderCount = jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single();
		Integer itemCount = jdbcClient.sql("SELECT COUNT(*) FROM order_items").query(Integer.class).single();
		Integer outboxCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single();
		UUID outboxAggregateId = jdbcClient.sql("SELECT aggregate_id FROM outbox_events").query(UUID.class).single();
		assertThat(orderCount).isEqualTo(1);
		assertThat(itemCount).isEqualTo(1);
		assertThat(outboxCount).isEqualTo(1);
		assertThat(outboxAggregateId).isEqualTo(first.id());
		assertThat(orderRepository.findByIdempotencyKey("idem-key-dup"))
				.contains(new StoredOrder(first, firstHash));
	}

	@Test
	void rollsBackOrderAndItemsWhenOutboxInsertFailsInSameTransaction() {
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
		UUID sharedEventId = UUID.randomUUID();

		orderRepository.insert(first, "idem-atomic-1", hasher.hash(first), OrderCreatedEvent.from(sharedEventId, first));

		assertThatThrownBy(() -> orderRepository.insert(
				second,
				"idem-atomic-2",
				hasher.hash(second),
				OrderCreatedEvent.from(sharedEventId, second)
		)).isInstanceOf(DataIntegrityViolationException.class);

		assertThat(orderRepository.findById(second.id())).isEmpty();
		assertThat(orderRepository.findByIdempotencyKey("idem-atomic-2")).isEmpty();
		assertThat(jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single()).isEqualTo(1);
		assertThat(jdbcClient.sql("SELECT COUNT(*) FROM order_items").query(Integer.class).single()).isEqualTo(1);
		assertThat(jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single()).isEqualTo(1);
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

		orderRepository.insert(first, "idem-key-pk-1", hash, OrderCreatedEvent.from(UUID.randomUUID(), first));

		assertThatThrownBy(() -> orderRepository.insert(
				samePrimaryKeyDifferentIdempotencyKey,
				"idem-key-pk-2",
				hash,
				OrderCreatedEvent.from(UUID.randomUUID(), samePrimaryKeyDifferentIdempotencyKey)
		))
				.isInstanceOf(DataIntegrityViolationException.class)
				.isNotInstanceOf(DuplicateIdempotencyKeyException.class);

		assertThat(jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single()).isEqualTo(1);
	}

	@RepeatedTest(5)
	void concurrentInsertsWithSameIdempotencyKeyAllowExactlyOneWinnerAndOneOutboxRow() throws Exception {
		int threadCount = 10;
		String sharedKey = "idem-key-concurrent-" + UUID.randomUUID();
		CountDownLatch ready = new CountDownLatch(threadCount);
		CountDownLatch startGate = new CountDownLatch(1);

		List<Order> winners = Collections.synchronizedList(new ArrayList<>());
		AtomicInteger duplicateCount = new AtomicInteger();
		List<Throwable> unexpectedErrors = Collections.synchronizedList(new ArrayList<>());

		try (ExecutorService executor = Executors.newFixedThreadPool(threadCount)) {
			List<Future<?>> futures = new ArrayList<>();
			for (int i = 0; i < threadCount; i++) {
				int itemCount = (i % 3) + 1;
				List<Order.ItemSpec> specs = new ArrayList<>(itemCount);
				for (int j = 0; j < itemCount; j++) {
					specs.add(new Order.ItemSpec(
							UUID.randomUUID(),
							j + 1,
							BigDecimal.valueOf(10 + i).add(new BigDecimal("0.25"))
					));
				}
				Order candidate = Order.create(CUSTOMER_ID, "EUR", specs, FIXED_CLOCK);
				String candidateHash = hasher.hash(candidate);
				OrderCreatedEvent candidateEvent = OrderCreatedEvent.from(UUID.randomUUID(), candidate);

				futures.add(executor.submit(() -> {
					ready.countDown();
					try {
						startGate.await();
						orderRepository.insert(candidate, sharedKey, candidateHash, candidateEvent);
						winners.add(candidate);
					}
					catch (DuplicateIdempotencyKeyException ex) {
						duplicateCount.incrementAndGet();
					}
					catch (Throwable ex) {
						unexpectedErrors.add(ex);
					}
				}));
			}

			assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
			startGate.countDown();

			for (Future<?> future : futures) {
				future.get(30, TimeUnit.SECONDS);
			}
		}

		assertThat(unexpectedErrors).isEmpty();
		assertThat(winners).hasSize(1);
		assertThat(duplicateCount.get()).isEqualTo(threadCount - 1);

		Order winner = winners.getFirst();
		Integer persistedOrderCount = jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single();
		Integer persistedItemCount = jdbcClient.sql("SELECT COUNT(*) FROM order_items").query(Integer.class).single();
		Integer persistedOutboxCount = jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single();
		UUID persistedOutboxAggregateId = jdbcClient.sql("SELECT aggregate_id FROM outbox_events")
				.query(UUID.class)
				.single();
		List<UUID> persistedProductIds = jdbcClient.sql(
						"SELECT product_id FROM order_items WHERE order_id = ? ORDER BY line_number")
				.param(winner.id())
				.query(UUID.class)
				.list();

		assertThat(persistedOrderCount).isEqualTo(1);
		assertThat(persistedItemCount).isEqualTo(winner.items().size());
		assertThat(persistedOutboxCount).isEqualTo(1);
		assertThat(persistedOutboxAggregateId).isEqualTo(winner.id());
		assertThat(persistedProductIds).containsExactlyElementsOf(
				winner.items().stream().map(OrderItem::productId).toList()
		);
		assertThat(orderRepository.findByIdempotencyKey(sharedKey))
				.contains(new StoredOrder(winner, hasher.hash(winner)));
	}

}
