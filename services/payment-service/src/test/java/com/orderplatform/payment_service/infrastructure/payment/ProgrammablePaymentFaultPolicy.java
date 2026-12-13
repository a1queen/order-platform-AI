package com.orderplatform.payment_service.infrastructure.payment;

import java.util.Objects;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;

import com.orderplatform.payment_service.domain.PaymentChargeCommand;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import com.orderplatform.payment_service.domain.TransientPaymentProviderException;

/**
 * Test-only {@link PaymentFaultPolicy} allowing unit and integration tests to script per-order fault sequences
 * (for example, failing transiently N times before succeeding) while keeping {@code src/main} completely stateless.
 */
public final class ProgrammablePaymentFaultPolicy implements PaymentFaultPolicy {

	private final PaymentFaultPolicy fallbackPolicy;
	private final ConcurrentHashMap<UUID, Queue<Consumer<PaymentProvider>>> scriptedStepsByOrderId =
			new ConcurrentHashMap<>();

	public ProgrammablePaymentFaultPolicy() {
		this(new StatelessSubCentPaymentFaultPolicy());
	}

	public ProgrammablePaymentFaultPolicy(PaymentFaultPolicy fallbackPolicy) {
		this.fallbackPolicy = Objects.requireNonNull(fallbackPolicy, "fallbackPolicy must not be null");
	}

	public ProgrammablePaymentFaultPolicy enqueueTransientFailures(UUID orderId, int failuresCount, String message) {
		Objects.requireNonNull(orderId, "orderId must not be null");
		if (failuresCount < 1) {
			throw new IllegalArgumentException("failuresCount must be >= 1");
		}
		Queue<Consumer<PaymentProvider>> queue = scriptedStepsByOrderId.computeIfAbsent(
				orderId,
				ignored -> new ConcurrentLinkedQueue<>()
		);
		for (int i = 0; i < failuresCount; i++) {
			queue.add(provider -> {
				throw new TransientPaymentProviderException(provider, message);
			});
		}
		return this;
	}

	public ProgrammablePaymentFaultPolicy enqueuePermanentDecline(UUID orderId, String failureReason) {
		Objects.requireNonNull(orderId, "orderId must not be null");
		scriptedStepsByOrderId.computeIfAbsent(orderId, ignored -> new ConcurrentLinkedQueue<>())
				.add(provider -> {
					throw new PermanentPaymentProviderException(provider, failureReason);
				});
		return this;
	}

	public ProgrammablePaymentFaultPolicy enqueueSuccess(UUID orderId) {
		Objects.requireNonNull(orderId, "orderId must not be null");
		scriptedStepsByOrderId.computeIfAbsent(orderId, ignored -> new ConcurrentLinkedQueue<>())
				.add(provider -> {
					// Explicit no-op override bypassing fallback sub-cent policy for this invocation.
				});
		return this;
	}

	public void clear() {
		scriptedStepsByOrderId.clear();
	}

	@Override
	public void evaluate(PaymentProvider provider, PaymentChargeCommand command) {
		Queue<Consumer<PaymentProvider>> queue = scriptedStepsByOrderId.get(command.orderId());
		if (queue != null) {
			Consumer<PaymentProvider> nextStep = queue.poll();
			if (nextStep != null) {
				nextStep.accept(provider);
				return;
			}
		}
		fallbackPolicy.evaluate(provider, command);
	}

}
