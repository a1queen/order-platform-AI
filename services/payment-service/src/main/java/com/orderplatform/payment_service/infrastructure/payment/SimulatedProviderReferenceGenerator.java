package com.orderplatform.payment_service.infrastructure.payment;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentProvider;

/**
 * Generates deterministic SHA-256 provider references for simulated PSP adapters so repeated invocations
 * with the same {@link PaymentChargeCommand} (same external idempotency key, currency, and amount) yield
 * the exact same reference string.
 */
final class SimulatedProviderReferenceGenerator {

	private SimulatedProviderReferenceGenerator() {
	}

	static String generate(PaymentProvider provider, PaymentChargeCommand command) {
		String canonicalInput = provider.code()
				+ "|" + command.idempotencyKey().value()
				+ "|" + command.money().currency()
				+ "|" + command.money().amount().toPlainString();
		byte[] digest = sha256(canonicalInput.getBytes(StandardCharsets.UTF_8));
		String prefix = "sim-" + provider.code().toLowerCase(Locale.ROOT) + "-";
		return prefix + HexFormat.of().formatHex(digest);
	}

	private static byte[] sha256(byte[] bytes) {
		try {
			return MessageDigest.getInstance("SHA-256").digest(bytes);
		}
		catch (NoSuchAlgorithmException ex) {
			throw new IllegalStateException("SHA-256 MessageDigest algorithm is unavailable", ex);
		}
	}

}
