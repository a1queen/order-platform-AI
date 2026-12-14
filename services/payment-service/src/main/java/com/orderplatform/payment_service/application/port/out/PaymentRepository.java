package com.orderplatform.payment_service.application.port.out;

import java.util.Optional;
import java.util.UUID;

import com.orderplatform.payment_service.domain.Payment;

/**
 * Outbound insert-only persistence port for {@link Payment} settlement records.
 * <p>
 * Write methods execute in their own short database transaction (implemented with plain
 * {@code @Transactional} {@code REQUIRED} propagation) and <strong>must NOT be called inside an existing open
 * database transaction</strong>. A PostgreSQL unique-constraint violation ({@code SQLState 23505}) aborts the
 * active database transaction, which would prevent catch-and-recover duplicate handling (such as recording a
 * {@link ProcessedEvent} in a separate short transaction after catching {@link DuplicateOrderPaymentException}).
 */
public interface PaymentRepository {

	Optional<Payment> findByOrderId(UUID orderId);

	boolean existsByOrderId(UUID orderId);

	/**
	 * Inserts a new {@link Payment} record in a short isolated database transaction.
	 * <p>
	 * Callers <strong>must NOT</strong> invoke this method inside an existing open database transaction
	 * (implementations use plain {@code @Transactional} {@code REQUIRED}).
	 *
	 * @throws DuplicateOrderPaymentException if a payment for {@code payment.orderId()} already exists
	 */
	void insert(Payment payment);

	/**
	 * Atomically inserts a new {@link Payment} record, its corresponding {@link ProcessedEvent} deduplication marker,
	 * and exactly one pending payment outbox event in a single short database transaction.
	 * <p>
	 * Callers <strong>must NOT</strong> invoke this method inside an existing open database transaction
	 * (implementations use plain {@code @Transactional} {@code REQUIRED}), and external payment provider calls
	 * must complete strictly before this method is entered.
	 *
	 * @throws DuplicateOrderPaymentException  if a payment for {@code payment.orderId()} already exists
	 * @throws DuplicateProcessedEventException if {@code processedEvent.eventId()} has already been recorded
	 */
	void insertWithProcessedEvent(Payment payment, ProcessedEvent processedEvent);

}
