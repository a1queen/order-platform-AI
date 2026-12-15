package com.orderplatform.payment_service;

import java.util.List;

import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Shared Testcontainers setup for integration tests. Image versions are pinned to match docker-compose.yml.
 * <p>
 * Both containers live in a lazy, non-Spring-managed static holder started once per JVM and cleaned up by
 * Testcontainers' Ryuk reaper on JVM exit. Only lightweight {@link JdbcConnectionDetails} and
 * {@link KafkaConnectionDetails} beans (neither {@code Startable} nor {@code AutoCloseable}) are registered in
 * Spring, preventing {@code TestcontainersLifecycleBeanPostProcessor} or Spring's bean destruction callbacks from
 * stopping the shared containers when an individual {@code ApplicationContext} closes.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

	public static PostgreSQLContainer postgresContainer() {
		return SharedContainers.POSTGRES;
	}

	public static KafkaContainer kafkaContainer() {
		return SharedContainers.KAFKA;
	}

	@Bean
	JdbcConnectionDetails jdbcConnectionDetails() {
		PostgreSQLContainer postgres = SharedContainers.POSTGRES;
		return new JdbcConnectionDetails() {
			@Override
			public String getUsername() {
				return postgres.getUsername();
			}

			@Override
			public String getPassword() {
				return postgres.getPassword();
			}

			@Override
			public String getJdbcUrl() {
				return postgres.getJdbcUrl();
			}

			@Override
			public String getDriverClassName() {
				return postgres.getDriverClassName();
			}
		};
	}

	@Bean
	KafkaConnectionDetails kafkaConnectionDetails() {
		KafkaContainer kafka = SharedContainers.KAFKA;
		return new KafkaConnectionDetails() {
			@Override
			public List<String> getBootstrapServers() {
				return List.of(kafka.getBootstrapServers());
			}

			@Override
			public String getSecurityProtocol() {
				return "PLAINTEXT";
			}
		};
	}

	private static final class SharedContainers {

		static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(
				DockerImageName.parse("postgres:17-alpine")
		);

		static final KafkaContainer KAFKA = new KafkaContainer(
				DockerImageName.parse("apache/kafka:4.3.1")
		).withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");

		static {
			Startables.deepStart(POSTGRES, KAFKA).join();
		}

		private SharedContainers() {
		}

	}

}
