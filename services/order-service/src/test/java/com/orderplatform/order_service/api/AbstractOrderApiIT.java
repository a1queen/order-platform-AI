package com.orderplatform.order_service.api;

import com.orderplatform.order_service.TestcontainersConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.client.RestTestClient;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class AbstractOrderApiIT {

	@LocalServerPort
	protected int port;

	@Autowired
	protected JdbcClient jdbcClient;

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

}
