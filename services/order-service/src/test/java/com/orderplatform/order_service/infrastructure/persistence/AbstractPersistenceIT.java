package com.orderplatform.order_service.infrastructure.persistence;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

@Tag("integration")
@DataJpaTest(properties = "spring.jpa.hibernate.ddl-auto=validate", showSql = false)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
abstract class AbstractPersistenceIT {

	@Autowired
	protected JdbcClient jdbcClient;

	@DynamicPropertySource
	static void configurePostgres(DynamicPropertyRegistry registry) {
		PostgreSQLContainer postgres = SharedPostgres.INSTANCE;
		registry.add("spring.datasource.url", postgres::getJdbcUrl);
		registry.add("spring.datasource.username", postgres::getUsername);
		registry.add("spring.datasource.password", postgres::getPassword);
		registry.add("spring.datasource.hikari.maximum-pool-size", () -> "5");
	}

	@BeforeEach
	void cleanDatabase() {
		jdbcClient.sql("TRUNCATE TABLE processed_events, outbox_events, order_items, orders").update();
	}

	protected Instant updatedAt(UUID orderId) {
		return jdbcClient.sql("SELECT updated_at FROM orders WHERE id = :orderId")
				.param("orderId", orderId)
				.query((rs, _) -> rs.getObject("updated_at", OffsetDateTime.class).toInstant())
				.single();
	}

	protected static OffsetDateTime toUtc(Instant instant) {
		return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
	}

	private static final class SharedPostgres {

		static final PostgreSQLContainer INSTANCE =
				new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

		static {
			INSTANCE.start();
		}

		private SharedPostgres() {
		}

	}

}
