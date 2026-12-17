package com.orderplatform.order_service.api;

import java.util.List;
import java.util.stream.IntStream;

import com.orderplatform.order_service.TestcontainersConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.client.RestTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class AbstractOrderApiIT {

	protected static final String ORDERS_PATH = "/api/v1/orders";

	@LocalServerPort
	protected int port;

	@Autowired
	protected JdbcClient jdbcClient;

	protected final JsonMapper jsonMapper = JsonMapper.builder().build();

	protected RestTestClient restClient;

	@BeforeEach
	void setUpBase() {
		jdbcClient.sql("TRUNCATE TABLE outbox_events, order_items, orders").update();
		restClient = RestTestClient.bindToServer()
				.baseUrl("http://localhost:" + port)
				.build();
	}

	protected int countOrders() {
		return jdbcClient.sql("SELECT COUNT(*) FROM orders").query(Integer.class).single();
	}

	protected int countOrderItems() {
		return jdbcClient.sql("SELECT COUNT(*) FROM order_items").query(Integer.class).single();
	}

	protected int countOutboxEvents() {
		return jdbcClient.sql("SELECT COUNT(*) FROM outbox_events").query(Integer.class).single();
	}

	/**
	 * Asserts a 400 validation {@code ProblemDetail} for collection-level {@code /api/v1/orders} endpoints
	 * (where {@code instance} equals {@link #ORDERS_PATH}) and returns the raw response body.
	 */
	protected String assertValidationProblem(RestTestClient.RequestHeadersSpec<?> requestSpec, String expectedField) {
		String responseBody = requestSpec.exchange()
				.expectStatus().isBadRequest()
				.expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
				.expectBody(String.class)
				.returnResult()
				.getResponseBody();

		assertThat(responseBody).isNotNull();
		JsonNode problem = jsonMapper.readTree(responseBody);
		assertThat(problem.get("type").asString()).isEqualTo("urn:order-platform:problem:validation-error");
		assertThat(problem.get("status").asInt()).isEqualTo(400);
		assertThat(problem.get("title").asString()).isEqualTo("Validation failed");
		assertThat(problem.get("instance").asString()).isEqualTo(ORDERS_PATH);

		JsonNode errors = problem.get("errors");
		assertThat(errors).isNotNull();
		assertThat(errors.isArray()).isTrue();
		assertThat(errors.isEmpty()).isFalse();

		List<String> fields = IntStream.range(0, errors.size())
				.mapToObj(i -> errors.get(i).get("field").asString())
				.toList();
		assertThat(fields).contains(expectedField);
		return responseBody;
	}

}
