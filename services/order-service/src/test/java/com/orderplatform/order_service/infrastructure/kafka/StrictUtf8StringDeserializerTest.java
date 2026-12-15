package com.orderplatform.order_service.infrastructure.kafka;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StrictUtf8StringDeserializerTest {

	private final StrictUtf8StringDeserializer deserializer = new StrictUtf8StringDeserializer();

	@Test
	void decodesValidUtf8AndPreservesNull() {
		assertThat(deserializer.deserialize("payment.events", "payment".getBytes(StandardCharsets.UTF_8)))
				.isEqualTo("payment");
		assertThat(deserializer.deserialize("payment.events", null)).isNull();
	}

	@Test
	void rejectsMalformedUtf8WithoutRetainingInputOrCause() {
		assertThatThrownBy(() -> deserializer.deserialize("payment.events", new byte[] {(byte) 0xc3, 0x28}))
				.isInstanceOf(SerializationException.class)
				.hasMessage("Invalid UTF-8 input")
				.hasNoCause();
	}

}