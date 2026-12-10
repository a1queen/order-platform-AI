package com.orderplatform.order_service.domain;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Currency;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

public final class Order {

	public static final int MAX_ITEMS = 100;

	private static final Pattern CURRENCY_PATTERN = Pattern.compile("^[A-Z]{3}$");

	private final UUID id;
	private final UUID customerId;
	private final String currency;
	private final OrderStatus status;
	private final BigDecimal totalAmount;
	private final Instant createdAt;
	private final List<OrderItem> items;

	private Order(
			UUID id,
			UUID customerId,
			String currency,
			OrderStatus status,
			BigDecimal totalAmount,
			Instant createdAt,
			List<OrderItem> items
	) {
		this.id = Objects.requireNonNull(id, "id must not be null");
		this.customerId = Objects.requireNonNull(customerId, "customerId must not be null");
		this.currency = Objects.requireNonNull(currency, "currency must not be null");
		this.status = Objects.requireNonNull(status, "status must not be null");
		this.totalAmount = MonetaryAmount.normalize(totalAmount);
		this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null").truncatedTo(ChronoUnit.MICROS);
		this.items = List.copyOf(Objects.requireNonNull(items, "items must not be null"));
	}

	public static Order create(UUID customerId, String currency, List<ItemSpec> itemSpecs, Clock clock) {
		Objects.requireNonNull(clock, "clock must not be null");

		List<ValidationViolation> violations = new ArrayList<>();

		if (customerId == null) {
			violations.add(new ValidationViolation("customerId", "must not be null"));
		}

		if (currency == null) {
			violations.add(new ValidationViolation("currency", "must not be null"));
		}
		else if (!isValidCurrency(currency)) {
			violations.add(new ValidationViolation("currency", "must be a valid 3-letter uppercase ISO 4217 code"));
		}

		List<OrderItem> validatedItems = new ArrayList<>();
		BigDecimal runningTotal = BigDecimal.ZERO;

		if (itemSpecs == null || itemSpecs.isEmpty()) {
			violations.add(new ValidationViolation("items", "must not be empty"));
		}
		else if (itemSpecs.size() > MAX_ITEMS) {
			violations.add(new ValidationViolation("items", "must contain at most " + MAX_ITEMS + " items"));
		}
		else {
			Set<UUID> seenProductIds = new HashSet<>();
			for (int i = 0; i < itemSpecs.size(); i++) {
				ItemSpec spec = itemSpecs.get(i);
				String prefix = "items[" + i + "]";
				if (spec == null) {
					violations.add(new ValidationViolation(prefix, "must not be null"));
					continue;
				}

				boolean itemValid = true;

				if (spec.productId() == null) {
					violations.add(new ValidationViolation(prefix + ".productId", "must not be null"));
					itemValid = false;
				}
				else if (!seenProductIds.add(spec.productId())) {
					violations.add(new ValidationViolation(prefix + ".productId", "duplicate productId is not allowed"));
					itemValid = false;
				}

				if (spec.quantity() == null) {
					violations.add(new ValidationViolation(prefix + ".quantity", "must not be null"));
					itemValid = false;
				}
				else if (spec.quantity() <= 0) {
					violations.add(new ValidationViolation(prefix + ".quantity", "must be greater than 0"));
					itemValid = false;
				}

				BigDecimal unitPrice = spec.unitPrice();
				if (unitPrice == null) {
					violations.add(new ValidationViolation(prefix + ".unitPrice", "must not be null"));
					itemValid = false;
				}
				else {
					if (!MonetaryAmount.isPositive(unitPrice)) {
						violations.add(new ValidationViolation(prefix + ".unitPrice", "must be greater than 0"));
						itemValid = false;
					}
					if (!MonetaryAmount.hasAllowedScale(unitPrice)) {
						violations.add(new ValidationViolation(
								prefix + ".unitPrice",
								"must have at most " + MonetaryAmount.MAX_SCALE + " decimal places"
						));
						itemValid = false;
					}
					if (!MonetaryAmount.isWithinMax(unitPrice)) {
						violations.add(new ValidationViolation(
								prefix + ".unitPrice",
								"must be at most " + MonetaryAmount.MAX_VALUE.toPlainString()
						));
						itemValid = false;
					}
				}

				if (itemValid) {
					OrderItem item = new OrderItem(spec.productId(), spec.quantity(), unitPrice);
					validatedItems.add(item);
					runningTotal = runningTotal.add(item.lineTotal());
				}
			}

			if (!validatedItems.isEmpty() && !MonetaryAmount.isWithinMax(runningTotal)) {
				violations.add(new ValidationViolation(
						"items",
						"computed total amount exceeds maximum allowed value of " + MonetaryAmount.MAX_VALUE.toPlainString()
				));
			}
		}

		if (!violations.isEmpty()) {
			throw new OrderValidationException(violations);
		}

		return new Order(
				UUID.randomUUID(),
				customerId,
				currency,
				OrderStatus.CREATED,
				runningTotal,
				clock.instant(),
				validatedItems
		);
	}

	public static Order restore(
			UUID id,
			UUID customerId,
			String currency,
			OrderStatus status,
			BigDecimal totalAmount,
			Instant createdAt,
			List<OrderItem> items
	) {
		Objects.requireNonNull(items, "items must not be null");
		if (items.isEmpty()) {
			throw new IllegalArgumentException("Order must contain at least one item");
		}
		if (!isValidCurrency(currency)) {
			throw new IllegalArgumentException("Invalid currency code: " + currency);
		}
		return new Order(id, customerId, currency, status, totalAmount, createdAt, items);
	}

	public static boolean isValidCurrency(String currency) {
		if (currency == null || !CURRENCY_PATTERN.matcher(currency).matches()) {
			return false;
		}
		try {
			Currency.getInstance(currency);
			return true;
		}
		catch (IllegalArgumentException ex) {
			return false;
		}
	}

	public UUID id() {
		return id;
	}

	public UUID customerId() {
		return customerId;
	}

	public String currency() {
		return currency;
	}

	public OrderStatus status() {
		return status;
	}

	public BigDecimal totalAmount() {
		return totalAmount;
	}

	public Instant createdAt() {
		return createdAt;
	}

	public List<OrderItem> items() {
		return items;
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (!(o instanceof Order other)) {
			return false;
		}
		return id.equals(other.id)
				&& customerId.equals(other.customerId)
				&& currency.equals(other.currency)
				&& status == other.status
				&& totalAmount.equals(other.totalAmount)
				&& createdAt.equals(other.createdAt)
				&& items.equals(other.items);
	}

	@Override
	public int hashCode() {
		return Objects.hash(id, customerId, currency, status, totalAmount, createdAt, items);
	}

	@Override
	public String toString() {
		return "Order[id=" + id
				+ ", customerId=" + customerId
				+ ", currency=" + currency
				+ ", status=" + status
				+ ", totalAmount=" + totalAmount
				+ ", createdAt=" + createdAt
				+ ", items=" + items + "]";
	}

	public record ItemSpec(UUID productId, Integer quantity, BigDecimal unitPrice) {
	}

}
