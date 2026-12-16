package com.orderplatform.order_service.api.pagination;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.orderplatform.order_service.application.OrderCursor;

public final class OrderCursorCodec {

	private static final int MAX_CURSOR_LENGTH = 128;
	private static final Pattern CURSOR_PATTERN = Pattern.compile("[A-Za-z0-9_-]+");
	private static final Pattern PAYLOAD_PATTERN = Pattern.compile(
			"(-?(?:0|[1-9][0-9]*)):([0-9]{6}):([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
	);
	private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();
	private static final Base64.Decoder DECODER = Base64.getUrlDecoder();

	public String encode(OrderCursor cursor) {
		Objects.requireNonNull(cursor, "cursor must not be null");
		Instant createdAt = cursor.createdAt().truncatedTo(ChronoUnit.MICROS);
		String payload = createdAt.getEpochSecond()
				+ ":" + String.format(Locale.ROOT, "%06d", createdAt.getNano() / 1_000)
				+ ":" + cursor.id();
		return ENCODER.encodeToString(payload.getBytes(StandardCharsets.US_ASCII));
	}

	public OrderCursor decode(String value) {
		if (value == null || value.isEmpty() || value.length() > MAX_CURSOR_LENGTH
				|| !CURSOR_PATTERN.matcher(value).matches()) {
			throw new InvalidOrderCursorException();
		}

		try {
			byte[] payloadBytes = DECODER.decode(value);
			if (!ENCODER.encodeToString(payloadBytes).equals(value)) {
				throw new InvalidOrderCursorException();
			}
			Matcher matcher = PAYLOAD_PATTERN.matcher(new String(payloadBytes, StandardCharsets.US_ASCII));
			if (!matcher.matches()) {
				throw new InvalidOrderCursorException();
			}

			long epochSecond = Long.parseLong(matcher.group(1));
			int microOfSecond = Integer.parseInt(matcher.group(2));
			Instant createdAt = Instant.ofEpochSecond(epochSecond, microOfSecond * 1_000L)
					.truncatedTo(ChronoUnit.MICROS);
			UUID id = UUID.fromString(matcher.group(3));
			OrderCursor cursor = new OrderCursor(createdAt, id);
			if (!encode(cursor).equals(value)) {
				throw new InvalidOrderCursorException();
			}
			return cursor;
		}
		catch (IllegalArgumentException | DateTimeException ex) {
			throw new InvalidOrderCursorException();
		}
	}

}