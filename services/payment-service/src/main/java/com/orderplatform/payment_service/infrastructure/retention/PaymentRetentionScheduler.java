package com.orderplatform.payment_service.infrastructure.retention;

import java.util.Objects;

import com.orderplatform.payment_service.application.PaymentRetentionWorker;
import org.springframework.scheduling.annotation.Scheduled;

public class PaymentRetentionScheduler {

	private final PaymentRetentionWorker paymentRetentionWorker;

	public PaymentRetentionScheduler(PaymentRetentionWorker paymentRetentionWorker) {
		this.paymentRetentionWorker = Objects.requireNonNull(
				paymentRetentionWorker,
				"paymentRetentionWorker must not be null"
		);
	}

	@Scheduled(fixedDelayString = "${payment.retention.poll-interval:1h}")
	public void pruneScheduled() {
		paymentRetentionWorker.pruneOnce();
	}

}