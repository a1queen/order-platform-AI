package com.orderplatform.payment_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StrictUtf8StringDeserializerTest {

	private final StrictUtf8StringDeserializer deserializer = new StrictUtf8StringDeserializer();

	@Test
	void returnsNullWhenBytesAreNullToPreserveTombstonesAndNullKeys() {
		assertThat(deserializer.deserialize("order.events", null)).isNull();
	}

	@Test
	void decodesValidUtf8BytesIncludingMultiByteCharacters() {
		String input = "{\"currency\":\"EUR\",\"note\":\"Payment €100 — café\"}";
		byte[] bytes = input.getBytes(StandardCharsets.UTF_8);

		assertThat(deserializer.deserialize("order.events", bytes)).isEqualTo(input);
	}

	@Test
	void rejectsMalformedUtf8BytesWithSerializationException() {
		byte[] invalidUtf8 = new byte[] { (byte) 0xFF, (byte) 0xFE };

		assertThatThrownBy(() -> deserializer.deserialize("order.events", invalidUtf8))
				.isInstanceOf(SerializationException.class)
				.hasMessageContaining("Invalid UTF-8");
	}

}
