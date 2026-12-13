package com.orderplatform.payment_service.application.port.in;

/**
 * Inbound application port for idempotently processing an {@code order.created} payment command.
 * <p>
 * Callers <strong>must NOT</strong> invoke {@link #process(ProcessOrderCreatedPaymentCommand)} inside an active
 * database transaction: outbound payment provider calls run strictly outside any open database transaction,
 * and repository write ports execute in short isolated {@code REQUIRED} transactions so unique-constraint
 * conflicts roll back cleanly before separate recovery transactions run.
 */
public interface ProcessOrderCreatedPaymentUseCase {

	PaymentProcessingOutcome process(ProcessOrderCreatedPaymentCommand command);

}
