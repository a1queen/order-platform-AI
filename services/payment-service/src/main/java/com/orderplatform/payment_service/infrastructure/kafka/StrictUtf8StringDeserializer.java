package com.orderplatform.payment_service.infrastructure.kafka;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Strict UTF-8 Kafka {@link Deserializer} delegate for {@code ErrorHandlingDeserializer}.
 * <p>
 * Unlike Kafka's default {@code StringDeserializer} (which silently replaces malformed byte sequences with
 * {@code U+FFFD}), this deserializer rejects invalid UTF-8 with {@link SerializationException} so poison-pill bytes
 * are captured as {@code DeserializationException} and routed to {@code order.events.dlt}.
 */
public class StrictUtf8StringDeserializer implements Deserializer<String> {

	@Override
	public String deserialize(String topic, byte[] data) {
		if (data == null) {
			return null;
		}
		CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
				.onMalformedInput(CodingErrorAction.REPORT)
				.onUnmappableCharacter(CodingErrorAction.REPORT);
		try {
			return decoder.decode(ByteBuffer.wrap(data)).toString();
		}
		catch (CharacterCodingException ex) {
			throw new SerializationException("Invalid UTF-8 byte sequence on topic '" + topic + "'", ex);
		}
	}

}
