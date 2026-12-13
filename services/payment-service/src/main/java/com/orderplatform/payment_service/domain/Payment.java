package com.orderplatform.payment_service.domain;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Immutable payment settlement aggregate recording either a {@link PaymentStatus#SUCCEEDED} charge
 * or a {@link PaymentStatus#FAILED} permanent provider decline for an order ({@code 1:1} by {@code orderId}).
 */
public record Payment(
		UUID id,
		UUID orderId,
		Money money,
		PaymentStatus status,
		PaymentProvider provider,
		String providerReference,
		String failureReason,
		Instant createdAt,
		Instant updatedAt
) {

	public static final int MAX_PROVIDER_REFERENCE_LENGTH = 128;
	public static final int MAX_FAILURE_REASON_LENGTH = 512;

	public Payment {
		if (id == null) {
			throw new PaymentDomainValidationException("id must not be null");
		}
		if (orderId == null) {
			throw new PaymentDomainValidationException("orderId must not be null");
		}
		if (money == null) {
			throw new PaymentDomainValidationException("money must not be null");
		}
		if (status == null) {
			throw new PaymentDomainValidationException("status must not be null");
		}
		if (provider == null) {
			throw new PaymentDomainValidationException("provider must not be null");
		}
		if (createdAt == null) {
			throw new PaymentDomainValidationException("createdAt must not be null");
		}
		if (updatedAt == null) {
			throw new PaymentDomainValidationException("updatedAt must not be null");
		}
		createdAt = createdAt.truncatedTo(ChronoUnit.MICROS);
		updatedAt = updatedAt.truncatedTo(ChronoUnit.MICROS);
		if (updatedAt.isBefore(createdAt)) {
			throw new PaymentDomainValidationException("updatedAt must not be before createdAt");
		}

		switch (status) {
			case SUCCEEDED -> {
				validateRequiredProviderReference(providerReference);
				if (failureReason != null) {
					throw new PaymentDomainValidationException(
							"failureReason must be null when status is SUCCEEDED"
					);
				}
			}
			case FAILED -> {
				validateOptionalProviderReference(providerReference);
				validateRequiredFailureReason(failureReason);
			}
		}
	}

	public static Payment succeeded(
			UUID id,
			UUID orderId,
			Money money,
			PaymentChargeResult chargeResult,
			Instant createdAt
	) {
		if (chargeResult == null) {
			throw new PaymentDomainValidationException("chargeResult must not be null");
		}
		return new Payment(
				id,
				orderId,
				money,
				PaymentStatus.SUCCEEDED,
				chargeResult.provider(),
				chargeResult.providerReference(),
				null,
				createdAt,
				createdAt
		);
	}

	public static Payment succeeded(
			UUID orderId,
			Money money,
			PaymentChargeResult chargeResult,
			Clock clock
	) {
		if (clock == null) {
			throw new PaymentDomainValidationException("clock must not be null");
		}
		return succeeded(UUID.randomUUID(), orderId, money, chargeResult, clock.instant());
	}

	public static Payment failed(
			UUID id,
			UUID orderId,
			Money money,
			PermanentPaymentProviderException failure,
			Instant createdAt
	) {
		if (failure == null) {
			throw new PaymentDomainValidationException("failure must not be null");
		}
		return new Payment(
				id,
				orderId,
				money,
				PaymentStatus.FAILED,
				failure.provider(),
				failure.providerReference(),
				failure.failureReason(),
				createdAt,
				createdAt
		);
	}

	public static Payment failed(
			UUID orderId,
			Money money,
			PermanentPaymentProviderException failure,
			Clock clock
	) {
		if (clock == null) {
			throw new PaymentDomainValidationException("clock must not be null");
		}
		return failed(UUID.randomUUID(), orderId, money, failure, clock.instant());
	}

	public static Payment restore(
			UUID id,
			UUID orderId,
			Money money,
			PaymentStatus status,
			PaymentProvider provider,
			String providerReference,
			String failureReason,
			Instant createdAt,
			Instant updatedAt
	) {
		return new Payment(
				id,
				orderId,
				money,
				status,
				provider,
				providerReference,
				failureReason,
				createdAt,
				updatedAt
		);
	}

	public BigDecimal amount() {
		return money.amount();
	}

	public String currency() {
		return money.currency();
	}

	private static void validateRequiredProviderReference(String providerReference) {
		if (providerReference == null || providerReference.isBlank()) {
			throw new PaymentDomainValidationException(
					"providerReference must not be null or blank when status is SUCCEEDED"
			);
		}
		validateTrimmedMaxLength("providerReference", providerReference, MAX_PROVIDER_REFERENCE_LENGTH);
	}

	private static void validateOptionalProviderReference(String providerReference) {
		if (providerReference == null) {
			return;
		}
		if (providerReference.isBlank()) {
			throw new PaymentDomainValidationException("providerReference must not be blank");
		}
		validateTrimmedMaxLength("providerReference", providerReference, MAX_PROVIDER_REFERENCE_LENGTH);
	}

	private static void validateRequiredFailureReason(String failureReason) {
		if (failureReason == null || failureReason.isBlank()) {
			throw new PaymentDomainValidationException(
					"failureReason must not be null or blank when status is FAILED"
			);
		}
		validateTrimmedMaxLength("failureReason", failureReason, MAX_FAILURE_REASON_LENGTH);
	}

	private static void validateTrimmedMaxLength(String fieldName, String value, int maxLength) {
		if (!value.strip().equals(value)) {
			throw new PaymentDomainValidationException(
					fieldName + " must not contain leading or trailing whitespace"
			);
		}
		if (value.length() > maxLength) {
			throw new PaymentDomainValidationException(
					fieldName + " must not exceed " + maxLength + " characters"
			);
		}
	}

}
