package com.orderplatform.payment_service.infrastructure.persistence;

import java.sql.SQLException;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

import com.orderplatform.payment_service.application.port.out.DuplicateOrderPaymentException;
import com.orderplatform.payment_service.application.port.out.DuplicateProcessedEventException;
import org.hibernate.exception.ConstraintViolationException;
import org.springframework.dao.DataIntegrityViolationException;

/**
 * Translates PostgreSQL unique-constraint violations ({@code SQLState 23505}) surfaced by Hibernate into
 * application-layer duplicate persistence exceptions without depending on PostgreSQL driver classes.
 * <p>
 * Only {@code uk_payments_order_id} and {@code pk_processed_events} are mapped; primary-key collisions on
 * {@code pk_payments} and all other integrity violations propagate untouched as {@link DataIntegrityViolationException}.
 */
final class PersistenceConstraintExceptionTranslator {

	static final String UNIQUE_VIOLATION_SQL_STATE = "23505";
	static final String UK_PAYMENTS_ORDER_ID = "uk_payments_order_id";
	static final String PK_PROCESSED_EVENTS = "pk_processed_events";

	private PersistenceConstraintExceptionTranslator() {
	}

	static RuntimeException translateOrderPaymentConflict(DataIntegrityViolationException ex, UUID orderId) {
		Objects.requireNonNull(ex, "ex must not be null");
		Objects.requireNonNull(orderId, "orderId must not be null");
		return translate(ex, orderId, null);
	}

	static RuntimeException translateProcessedEventConflict(DataIntegrityViolationException ex, UUID eventId) {
		Objects.requireNonNull(ex, "ex must not be null");
		Objects.requireNonNull(eventId, "eventId must not be null");
		return translate(ex, null, eventId);
	}

	static RuntimeException translate(
			DataIntegrityViolationException ex,
			UUID orderId,
			UUID eventId
	) {
		Objects.requireNonNull(ex, "ex must not be null");
		Throwable current = ex;
		while (current != null) {
			if (current instanceof ConstraintViolationException cve && hasUniqueViolationSqlState(cve)) {
				String normalizedConstraint = normalizeConstraintName(cve.getConstraintName());
				if (UK_PAYMENTS_ORDER_ID.equals(normalizedConstraint) && orderId != null) {
					return new DuplicateOrderPaymentException(orderId, ex);
				}
				if (PK_PROCESSED_EVENTS.equals(normalizedConstraint) && eventId != null) {
					return new DuplicateProcessedEventException(eventId, ex);
				}
			}
			current = current.getCause();
		}
		return ex;
	}

	private static boolean hasUniqueViolationSqlState(ConstraintViolationException cve) {
		if (UNIQUE_VIOLATION_SQL_STATE.equals(cve.getSQLState())) {
			return true;
		}
		SQLException sqlException = cve.getSQLException();
		while (sqlException != null) {
			if (UNIQUE_VIOLATION_SQL_STATE.equals(sqlException.getSQLState())) {
				return true;
			}
			sqlException = sqlException.getNextException();
		}
		return false;
	}

	static String normalizeConstraintName(String rawConstraintName) {
		if (rawConstraintName == null) {
			return null;
		}
		String unquoted = rawConstraintName.replace("\"", "").strip();
		int lastDot = unquoted.lastIndexOf('.');
		String unqualified = (lastDot >= 0) ? unquoted.substring(lastDot + 1).strip() : unquoted;
		return unqualified.toLowerCase(Locale.ROOT);
	}

}
