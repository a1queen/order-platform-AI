package com.orderplatform.payment_service.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.orderplatform.payment_service.TestcontainersConfiguration;
import com.orderplatform.payment_service.application.port.out.PaymentRepository;
import com.orderplatform.payment_service.application.port.out.ProcessedEvent;
import com.orderplatform.payment_service.domain.Money;
import com.orderplatform.payment_service.domain.Payment;
import com.orderplatform.payment_service.domain.PaymentChargeResult;
import com.orderplatform.payment_service.domain.PaymentProvider;
import com.orderplatform.payment_service.domain.PermanentPaymentProviderException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.client.RestTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GetPaymentIT {

	private static final String PAYMENTS_PATH = "/api/v1/payments";
	private static final Instant FIXED_TIMESTAMP = Instant.parse("2026-05-01T12:34:56.123456Z");

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@LocalServerPort
	private int port;

	@Autowired
	private PaymentRepository paymentRepository;

	@Autowired
	private JdbcClient jdbcClient;

	private RestTestClient restClient;

	@BeforeEach
	void setUp() {
		jdbcClient.sql("TRUNCATE TABLE payments, processed_events, outbox_events").update();
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	@Test
	void returns200OkForSucceededPaymentWithScaleFourAmountStringAndProviderReference() {
		UUID paymentId = UUID.randomUUID();
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();

		Payment succeeded = Payment.succeeded(
				paymentId,
				orderId,
				Money.of(new BigDecimal("250.7500"), "PLN"),
				new PaymentChargeResult(PaymentProvider.of("BLIK"), "sim-blik-it-ref"),
				FIXED_TIMESTAMP
		);
		paymentRepository.insertWithProcessedEvent(
				succeeded,
				ProcessedEvent.orderCreated(eventId, orderId, FIXED_TIMESTAMP)
		);

		var result = restClient.get()
				.uri(PAYMENTS_PATH + "/" + orderId)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode json = jsonMapper.readTree(result.getResponseBody());
		assertThat(json.get("id").asString()).isEqualTo(paymentId.toString());
		assertThat(json.get("orderId").asString()).isEqualTo(orderId.toString());
		assertThat(json.get("amount").isString()).isTrue();
		assertThat(json.get("amount").asString()).isEqualTo("250.7500");
		assertThat(json.get("currency").asString()).isEqualTo("PLN");
		assertThat(json.get("status").asString()).isEqualTo("SUCCEEDED");
		assertThat(json.get("provider").asString()).isEqualTo("BLIK");
		assertThat(json.get("providerReference").asString()).isEqualTo("sim-blik-it-ref");
		assertThat(json.get("failureReason").isNull()).isTrue();
		assertThat(Instant.parse(json.get("createdAt").asString())).isEqualTo(FIXED_TIMESTAMP);
		assertThat(Instant.parse(json.get("updatedAt").asString())).isEqualTo(FIXED_TIMESTAMP);
	}

	@Test
	void returns200OkForFailedPaymentWithFailureReasonAndNullProviderReference() {
		UUID paymentId = UUID.randomUUID();
		UUID orderId = UUID.randomUUID();
		UUID eventId = UUID.randomUUID();

		Payment failed = Payment.failed(
				paymentId,
				orderId,
				Money.of(new BigDecimal("42.0042"), "EUR"),
				new PermanentPaymentProviderException(PaymentProvider.of("STRIPE_CARD"), "Card declined by issuer"),
				FIXED_TIMESTAMP
		);
		paymentRepository.insertWithProcessedEvent(
				failed,
				ProcessedEvent.orderCreated(eventId, orderId, FIXED_TIMESTAMP)
		);

		var result = restClient.get()
				.uri(PAYMENTS_PATH + "/" + orderId)
				.exchange()
				.expectStatus().isOk()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
				.expectBody(String.class)
				.returnResult();

		JsonNode json = jsonMapper.readTree(result.getResponseBody());
		assertThat(json.get("id").asString()).isEqualTo(paymentId.toString());
		assertThat(json.get("orderId").asString()).isEqualTo(orderId.toString());
		assertThat(json.get("amount").asString()).isEqualTo("42.0042");
		assertThat(json.get("currency").asString()).isEqualTo("EUR");
		assertThat(json.get("status").asString()).isEqualTo("FAILED");
		assertThat(json.get("provider").asString()).isEqualTo("STRIPE_CARD");
		assertThat(json.get("providerReference").isNull()).isTrue();
		assertThat(json.get("failureReason").asString()).isEqualTo("Card declined by issuer");
	}

	@Test
	void returns404ProblemDetailWhenPaymentDoesNotExist() {
		UUID unknownOrderId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
		String path = PAYMENTS_PATH + "/" + unknownOrderId;

		restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isEqualTo(HttpStatus.NOT_FOUND)
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody()
				.jsonPath("$.type").isEqualTo("urn:order-platform:problem:payment-not-found")
				.jsonPath("$.title").isEqualTo("Payment not found")
				.jsonPath("$.status").isEqualTo(404)
				.jsonPath("$.detail").isEqualTo("Payment for order '" + unknownOrderId + "' was not found.")
				.jsonPath("$.instance").isEqualTo(path);
	}

	@Test
	void returns400ValidationProblemDetailWhenOrderIdIsMalformedUuid() {
		String path = PAYMENTS_PATH + "/not-a-uuid";

		restClient.get()
				.uri(path)
				.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody()
				.jsonPath("$.type").isEqualTo("urn:order-platform:problem:validation-error")
				.jsonPath("$.title").isEqualTo("Validation failed")
				.jsonPath("$.status").isEqualTo(400)
				.jsonPath("$.instance").isEqualTo(path)
				.jsonPath("$.errors.length()").isEqualTo(1)
				.jsonPath("$.errors[0].field").isEqualTo("orderId")
				.jsonPath("$.errors[0].message").isEqualTo("invalid value format");
	}

}
