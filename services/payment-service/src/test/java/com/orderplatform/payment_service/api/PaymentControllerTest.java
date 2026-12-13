package com.orderplatform.payment_service.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.api.error.ApiExceptionHandler;
import com.orderplatform.payment_service.application.port.in.GetPaymentByOrderIdUseCase;
import com.orderplatform.payment_service.application.port.in.PaymentNotFoundException;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class PaymentControllerTest {

	private static final UUID PAYMENT_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
	private static final UUID ORDER_ID = UUID.fromString("99999999-8888-7777-6666-555555555555");
	private static final Instant TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	@Mock
	private GetPaymentByOrderIdUseCase getPaymentByOrderIdUseCase;

	private MockMvc mockMvc;

	@BeforeEach
	void setUp() {
		mockMvc = MockMvcBuilders.standaloneSetup(new PaymentController(getPaymentByOrderIdUseCase))
				.setControllerAdvice(new ApiExceptionHandler())
				.build();
	}

	@Test
	void returns200OkForSucceededPayment() throws Exception {
		Payment payment = Payment.succeeded(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal("99.9900"), "PLN"),
				new PaymentChargeResult(PaymentProvider.of("BLIK"), "sim-blik-ref"),
				TIMESTAMP
		);
		when(getPaymentByOrderIdUseCase.getByOrderId(ORDER_ID)).thenReturn(payment);

		mockMvc.perform(get("/api/v1/payments/{orderId}", ORDER_ID))
				.andExpect(status().isOk())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
				.andExpect(jsonPath("$.id").value(PAYMENT_ID.toString()))
				.andExpect(jsonPath("$.orderId").value(ORDER_ID.toString()))
				.andExpect(jsonPath("$.amount").value("99.9900"))
				.andExpect(jsonPath("$.currency").value("PLN"))
				.andExpect(jsonPath("$.status").value("SUCCEEDED"))
				.andExpect(jsonPath("$.provider").value("BLIK"))
				.andExpect(jsonPath("$.providerReference").value("sim-blik-ref"))
				.andExpect(jsonPath("$.failureReason").value(nullValue()));
	}

	@Test
	void returns200OkForFailedPaymentWithFailureReason() throws Exception {
		Payment payment = Payment.failed(
				PAYMENT_ID,
				ORDER_ID,
				Money.of(new BigDecimal("42.0042"), "EUR"),
				new PermanentPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "Card declined"),
				TIMESTAMP
		);
		when(getPaymentByOrderIdUseCase.getByOrderId(ORDER_ID)).thenReturn(payment);

		mockMvc.perform(get("/api/v1/payments/{orderId}", ORDER_ID))
				.andExpect(status().isOk())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
				.andExpect(jsonPath("$.status").value("FAILED"))
				.andExpect(jsonPath("$.provider").value("STRIPE_CARD"))
				.andExpect(jsonPath("$.providerReference").value(nullValue()))
				.andExpect(jsonPath("$.failureReason").value("Card declined"));
	}

	@Test
	void returns404ProblemDetailWhenPaymentNotFound() throws Exception {
		when(getPaymentByOrderIdUseCase.getByOrderId(ORDER_ID)).thenThrow(new PaymentNotFoundException(ORDER_ID));
		String path = "/api/v1/payments/" + ORDER_ID;

		mockMvc.perform(get(path))
				.andExpect(status().isNotFound())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.type").value("urn:order-platform:problem:payment-not-found"))
				.andExpect(jsonPath("$.title").value("Payment not found"))
				.andExpect(jsonPath("$.status").value(404))
				.andExpect(jsonPath("$.detail").value("Payment for order '" + ORDER_ID + "' was not found."))
				.andExpect(jsonPath("$.instance").value(path));
	}

	@Test
	void returns400ProblemDetailWhenOrderIdIsMalformedUuid() throws Exception {
		String path = "/api/v1/payments/not-a-uuid";

		mockMvc.perform(get(path))
				.andExpect(status().isBadRequest())
				.andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
				.andExpect(jsonPath("$.type").value("urn:order-platform:problem:validation-error"))
				.andExpect(jsonPath("$.title").value("Validation failed"))
				.andExpect(jsonPath("$.status").value(400))
				.andExpect(jsonPath("$.instance").value(path))
				.andExpect(jsonPath("$.errors.length()").value(1))
				.andExpect(jsonPath("$.errors[0].field").value("orderId"))
				.andExpect(jsonPath("$.errors[0].message").value("invalid value format"));
	}

}
