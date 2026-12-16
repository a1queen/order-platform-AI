package com.orderplatform.order_service.infrastructure.persistence;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.order_service.application.OrderListQuery;
import com.orderplatform.order_service.application.OrderPage;
import com.orderplatform.order_service.application.port.OrderQueryPort;
import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderItem;
import com.orderplatform.order_service.domain.OrderStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JdbcOrderQueryAdapter implements OrderQueryPort {

	private static final String ORDER_COLUMNS = """
			SELECT id, customer_id, currency, status, total_amount, created_at
			FROM orders
			WHERE 1 = 1
			""";

	private final JdbcClient jdbcClient;

	JdbcOrderQueryAdapter(JdbcClient jdbcClient) {
		this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient must not be null");
	}

	@Override
	@Transactional(readOnly = true)
	public OrderPage findPage(OrderListQuery query) {
		Objects.requireNonNull(query, "query must not be null");

		StringBuilder sql = new StringBuilder(ORDER_COLUMNS);
		if (query.customerId() != null) {
			sql.append(" AND customer_id = :customerId");
		}
		if (query.status() != null) {
			sql.append(" AND status = :status");
		}
		if (query.cursor() != null) {
			sql.append(" AND (created_at, id) < (:cursorCreatedAt, :cursorId)");
		}
		sql.append(" ORDER BY created_at DESC, id DESC LIMIT :fetchLimit");

		JdbcClient.StatementSpec statement = jdbcClient.sql(sql.toString());
		if (query.customerId() != null) {
			statement.param("customerId", query.customerId());
		}
		if (query.status() != null) {
			statement.param("status", query.status().name());
		}
		if (query.cursor() != null) {
			statement.param("cursorCreatedAt", toUtcMicros(query.cursor().createdAt()));
			statement.param("cursorId", query.cursor().id());
		}
		List<OrderRow> queriedOrders = statement
				.param("fetchLimit", query.limit() + 1)
				.query((rs, _) -> new OrderRow(
						rs.getObject("id", UUID.class),
						rs.getObject("customer_id", UUID.class),
						rs.getString("currency"),
						OrderStatus.valueOf(rs.getString("status")),
						rs.getBigDecimal("total_amount"),
						rs.getObject("created_at", OffsetDateTime.class).toInstant()
				))
				.list();

		if (queriedOrders.isEmpty()) {
			return new OrderPage(List.of(), false);
		}

		boolean hasMore = queriedOrders.size() > query.limit();
		List<OrderRow> pageRows = hasMore
				? queriedOrders.subList(0, query.limit())
				: queriedOrders;
		List<UUID> orderIds = pageRows.stream().map(OrderRow::id).toList();
		Map<UUID, List<OrderItem>> itemsByOrderId = fetchItems(orderIds);
		List<Order> orders = pageRows.stream()
				.map(row -> Order.restore(
						row.id(),
						row.customerId(),
						row.currency(),
						row.status(),
						row.totalAmount(),
						row.createdAt(),
						itemsByOrderId.get(row.id())
				))
				.toList();
		return new OrderPage(orders, hasMore);
	}

	private Map<UUID, List<OrderItem>> fetchItems(List<UUID> orderIds) {
		Map<UUID, List<OrderItem>> itemsByOrderId = new HashMap<>();
		orderIds.forEach(orderId -> itemsByOrderId.put(orderId, new ArrayList<>()));

		List<ItemRow> items = jdbcClient.sql("""
				SELECT order_id, product_id, quantity, unit_price
				FROM order_items
				WHERE order_id IN (:orderIds)
				ORDER BY order_id, line_number
				""")
				.param("orderIds", orderIds)
				.query((rs, _) -> new ItemRow(
						rs.getObject("order_id", UUID.class),
						rs.getObject("product_id", UUID.class),
						rs.getInt("quantity"),
						rs.getBigDecimal("unit_price")
				))
				.list();
		for (ItemRow item : items) {
			itemsByOrderId.get(item.orderId()).add(new OrderItem(item.productId(), item.quantity(), item.unitPrice()));
		}
		return itemsByOrderId;
	}

	private static OffsetDateTime toUtcMicros(Instant instant) {
		return OffsetDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
	}

	private record OrderRow(
			UUID id,
			UUID customerId,
			String currency,
			OrderStatus status,
			BigDecimal totalAmount,
			Instant createdAt
	) {
	}

	private record ItemRow(UUID orderId, UUID productId, int quantity, BigDecimal unitPrice) {
	}

}