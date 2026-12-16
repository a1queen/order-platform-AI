package com.orderplatform.order_service.api.pagination;

import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

import com.orderplatform.order_service.application.OrderCursor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OrderCursorCodecTest {

	private static final UUID ORDER_ID = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");

	private final OrderCursorCodec codec = new OrderCursorCodec();

	@Test
	void roundTripsCursorAtPostgresMicrosecondPrecision() {
		OrderCursor cursor = new OrderCursor(Instant.parse("2026-06-01T12:34:56.123456789Z"), ORDER_ID);

		String encoded = codec.encode(cursor);
		OrderCursor decoded = codec.decode(encoded);

		assertThat(decoded.createdAt()).isEqualTo(Instant.parse("2026-06-01T12:34:56.123456Z"));
		assertThat(decoded.id()).isEqualTo(ORDER_ID);
		assertThat(codec.encode(decoded)).isEqualTo(encoded);
	}

	@ParameterizedTest
	@MethodSource("invalidCursors")
	void rejectsMalformedBlankPaddedAndOversizedCursors(String cursor) {
		assertThatThrownBy(() -> codec.decode(cursor))
				.isInstanceOf(InvalidOrderCursorException.class)
				.hasMessage("The cursor is invalid.");
	}

	private static Stream<String> invalidCursors() {
		return Stream.of(null, "", " ", "  \t", "not-a-cursor", "YWJj", "AA==", "A".repeat(129));
	}

}