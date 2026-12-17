package com.orderplatform.payment_service.api.error;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FieldViolationTest {

	@Test
	void constructsValidFieldViolation() {
		FieldViolation violation = new FieldViolation("orderId", "invalid value format");

		assertThat(violation.field()).isEqualTo("orderId");
		assertThat(violation.message()).isEqualTo("invalid value format");
	}

	@Test
	void rejectsNullFieldOrMessage() {
		assertThatThrownBy(() -> new FieldViolation(null, "invalid value format"))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("field must not be null");

		assertThatThrownBy(() -> new FieldViolation("orderId", null))
				.isInstanceOf(NullPointerException.class)
				.hasMessage("message must not be null");
	}

}
