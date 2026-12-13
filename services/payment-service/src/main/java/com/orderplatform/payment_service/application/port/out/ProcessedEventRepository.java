package com.orderplatform.payment_service.application.port.out;

import java.util.UUID;

/**
 * Outbound insert-only persistence port for {@link ProcessedEvent} deduplication markers.
 * <p>
 * Write operations execute in a short database transaction (implemented with plain {@code @Transactional}
 * {@code REQUIRED} propagation) and <strong>must NOT be called inside an existing open database transaction</strong>.
 */
public interface ProcessedEventRepository {

	boolean existsByEventId(UUID eventId);

	/**
	 * Inserts a {@link ProcessedEvent} deduplication marker in a short isolated database transaction.
	 * <p>
	 * Callers <strong>must NOT</strong> invoke this method inside an existing open database transaction
	 * (implementations use plain {@code @Transactional} {@code REQUIRED}). In particular, when recovering from
	 * {@link DuplicateOrderPaymentException} for a different {@code eventId}, this method must run in its own
	 * fresh short transaction after the failed {@code insertWithProcessedEvent} transaction has rolled back.
	 *
	 * @throws DuplicateProcessedEventException if {@code processedEvent.eventId()} already exists
	 */
	void insert(ProcessedEvent processedEvent);

}
