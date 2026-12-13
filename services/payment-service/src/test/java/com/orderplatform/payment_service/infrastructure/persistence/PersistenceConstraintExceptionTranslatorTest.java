package com.orderplatform.payment_service.infrastructure.persistence;

import java.sql.SQLException;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.DuplicateOrderPaymentException;
import com.orderplatform.payment_service.application.port.out.DuplicateProcessedEventException;
import org.hibernate.exception.ConstraintViolationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataIntegrityViolationException;

import static org.assertj.core.api.Assertions.assertThat;

class PersistenceConstraintExceptionTranslatorTest {

	private static final UUID ORDER_ID = UUID.fromString("66666666-6666-6666-6666-666666666666");
	private static final UUID EVENT_ID = UUID.fromString("77777777-7777-7777-7777-777777777777");

	@ParameterizedTest
	@ValueSource(strings = {
			"uk_payments_order_id",
			"UK_PAYMENTS_ORDER_ID",
			"\"uk_payments_order_id\"",
			"public.uk_payments_order_id",
			"\"public\".\"UK_PAYMENTS_ORDER_ID\""
	})
	void translatesOrderIdUniqueConstraintToDuplicateOrderPaymentException(String rawConstraintName) {
		DataIntegrityViolationException ex = wrapConstraintViolation("23505", rawConstraintName);

		RuntimeException translated = PersistenceConstraintExceptionTranslator.translate(ex, ORDER_ID, EVENT_ID);

		assertThat(translated).isInstanceOf(DuplicateOrderPaymentException.class);
		assertThat(((DuplicateOrderPaymentException) translated).orderId()).isEqualTo(ORDER_ID);
		assertThat(translated).hasCause(ex);
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"pk_processed_events",
			"PK_PROCESSED_EVENTS",
			"\"pk_processed_events\"",
			"public.pk_processed_events",
			"\"PUBLIC\".\"PK_PROCESSED_EVENTS\""
	})
	void translatesProcessedEventsPkToDuplicateProcessedEventException(String rawConstraintName) {
		DataIntegrityViolationException ex = wrapConstraintViolation("23505", rawConstraintName);

		RuntimeException translated = PersistenceConstraintExceptionTranslator.translate(ex, ORDER_ID, EVENT_ID);

		assertThat(translated).isInstanceOf(DuplicateProcessedEventException.class);
		assertThat(((DuplicateProcessedEventException) translated).eventId()).isEqualTo(EVENT_ID);
		assertThat(translated).hasCause(ex);
	}

	@Test
	void leavesPkPaymentsAndNon23505ViolationsUntouched() {
		DataIntegrityViolationException pkPaymentsViolation = wrapConstraintViolation("23505", "pk_payments");
		assertThat(PersistenceConstraintExceptionTranslator.translate(pkPaymentsViolation, ORDER_ID, EVENT_ID))
				.isSameAs(pkPaymentsViolation);

		DataIntegrityViolationException checkViolation = wrapConstraintViolation("23514", "uk_payments_order_id");
		assertThat(PersistenceConstraintExceptionTranslator.translate(checkViolation, ORDER_ID, EVENT_ID))
				.isSameAs(checkViolation);

		DataIntegrityViolationException nullConstraintViolation = wrapConstraintViolation("23505", null);
		assertThat(PersistenceConstraintExceptionTranslator.translate(nullConstraintViolation, ORDER_ID, EVENT_ID))
				.isSameAs(nullConstraintViolation);
	}

	private static DataIntegrityViolationException wrapConstraintViolation(String sqlState, String constraintName) {
		SQLException sqlException = new SQLException("Simulated constraint violation", sqlState);
		ConstraintViolationException hibernateViolation = new ConstraintViolationException(
				"could not execute statement",
				sqlException,
				constraintName
		);
		return new DataIntegrityViolationException("Constraint violation", hibernateViolation);
	}

}
