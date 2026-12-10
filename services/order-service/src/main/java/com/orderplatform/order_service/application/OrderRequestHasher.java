package com.orderplatform.order_service.application;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import com.orderplatform.order_service.domain.Order;
import com.orderplatform.order_service.domain.OrderItem;

/**
 * Computes a deterministic SHA-256 hex digest over the canonical order creation payload
 * ({@code customerId}, {@code currency}, and {@code items} sorted by {@code productId}
 * with {@code unitPrice} normalized via {@code stripTrailingZeros().toPlainString()}).
 */
public final class OrderRequestHasher {

	private static final HexFormat HEX_FORMAT = HexFormat.of();

	public String hash(Order order) {
		Objects.requireNonNull(order, "order must not be null");
		byte[] payloadBytes = canonicalPayload(order).getBytes(StandardCharsets.UTF_8);
		return HEX_FORMAT.formatHex(sha256(payloadBytes));
	}

	String canonicalPayload(Order order) {
		List<OrderItem> sortedItems = order.items().stream()
				.sorted(Comparator.comparing(item -> item.productId().toString()))
				.toList();

		StringBuilder sb = new StringBuilder();
		sb.append("{\"customerId\":\"").append(order.customerId()).append('"')
				.append(",\"currency\":\"").append(order.currency()).append('"')
				.append(",\"items\":[");

		for (int i = 0; i < sortedItems.size(); i++) {
			if (i > 0) {
				sb.append(',');
			}
			OrderItem item = sortedItems.get(i);
			sb.append("{\"productId\":\"").append(item.productId()).append('"')
					.append(",\"quantity\":").append(item.quantity())
					.append(",\"unitPrice\":\"").append(item.unitPrice().stripTrailingZeros().toPlainString()).append("\"}");
		}

		sb.append("]}");
		return sb.toString();
	}

	private static byte[] sha256(byte[] input) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(input);
		}
		catch (NoSuchAlgorithmException ex) {
			throw new IllegalStateException("SHA-256 algorithm is not available", ex);
		}
	}

}
