package com.orderplatform.payment_service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.testcontainers.lifecycle.TestcontainersLifecycleApplicationContextInitializer;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class SharedTestcontainersReuseIT {

	private static final String PRIMARY_KEY = "primary";
	private static final String SECONDARY_KEY = "secondary";
	private static final Map<String, ContextSnapshot> SNAPSHOTS = new ConcurrentHashMap<>();

	@Autowired
	private ApplicationContext primaryContext;

	@Autowired
	private JdbcConnectionDetails primaryJdbcConnectionDetails;

	@Autowired
	private KafkaConnectionDetails primaryKafkaConnectionDetails;

	@Autowired
	private JdbcClient primaryJdbcClient;

	@Autowired
	private KafkaAdmin primaryKafkaAdmin;

	@BeforeAll
	static void resetSnapshots() {
		SNAPSHOTS.clear();
	}

	@AfterAll
	static void verifyDistinctContextsSharedExactSameContainers() {
		assertThat(SNAPSHOTS).containsOnlyKeys(PRIMARY_KEY, SECONDARY_KEY);

		ContextSnapshot primary = SNAPSHOTS.get(PRIMARY_KEY);
		ContextSnapshot secondary = SNAPSHOTS.get(SECONDARY_KEY);

		assertThat(primary.applicationContext()).isNotSameAs(secondary.applicationContext());
		assertThat(primary.postgresContainerId())
				.isNotBlank()
				.isEqualTo(secondary.postgresContainerId())
				.isEqualTo(TestcontainersConfiguration.postgresContainer().getContainerId());
		assertThat(primary.kafkaContainerId())
				.isNotBlank()
				.isEqualTo(secondary.kafkaContainerId())
				.isEqualTo(TestcontainersConfiguration.kafkaContainer().getContainerId());
		assertThat(primary.jdbcUrl())
				.isEqualTo(secondary.jdbcUrl())
				.isEqualTo(TestcontainersConfiguration.postgresContainer().getJdbcUrl());
		assertThat(primary.bootstrapServers())
				.isEqualTo(secondary.bootstrapServers())
				.containsExactly(TestcontainersConfiguration.kafkaContainer().getBootstrapServers());
	}

	@Test
	void primaryContextConnectsToSharedContainersAndClosingTransientContextDoesNotStopThem() {
		SNAPSHOTS.put(PRIMARY_KEY, captureAndVerify(
				primaryContext,
				primaryJdbcConnectionDetails,
				primaryKafkaConnectionDetails,
				primaryJdbcClient,
				primaryKafkaAdmin
		));

		new ApplicationContextRunner()
				.withInitializer(new TestcontainersLifecycleApplicationContextInitializer())
				.withUserConfiguration(TestcontainersConfiguration.class)
				.run(closedOnExitContext -> {
					assertThat(closedOnExitContext).hasSingleBean(JdbcConnectionDetails.class);
					assertThat(closedOnExitContext).hasSingleBean(KafkaConnectionDetails.class);
				});

		assertThat(TestcontainersConfiguration.postgresContainer().isRunning()).isTrue();
		assertThat(TestcontainersConfiguration.kafkaContainer().isRunning()).isTrue();
	}

	@Nested
	@TestPropertySource(properties = "payment.test.context-variant=secondary")
	class SecondaryContext {

		@Autowired
		private ApplicationContext secondaryContext;

		@Autowired
		private JdbcConnectionDetails secondaryJdbcConnectionDetails;

		@Autowired
		private KafkaConnectionDetails secondaryKafkaConnectionDetails;

		@Autowired
		private JdbcClient secondaryJdbcClient;

		@Autowired
		private KafkaAdmin secondaryKafkaAdmin;

		@Test
		void secondaryContextConnectsToSharedContainers() {
			SNAPSHOTS.put(SECONDARY_KEY, captureAndVerify(
					secondaryContext,
					secondaryJdbcConnectionDetails,
					secondaryKafkaConnectionDetails,
					secondaryJdbcClient,
					secondaryKafkaAdmin
			));
		}

	}

	private static ContextSnapshot captureAndVerify(
			ApplicationContext context,
			JdbcConnectionDetails jdbcConnectionDetails,
			KafkaConnectionDetails kafkaConnectionDetails,
			JdbcClient jdbcClient,
			KafkaAdmin kafkaAdmin
	) {
		Integer probe = jdbcClient.sql("SELECT 1").query(Integer.class).single();
		assertThat(probe).isEqualTo(1);

		assertThat(TestcontainersConfiguration.postgresContainer().isRunning()).isTrue();
		assertThat(TestcontainersConfiguration.kafkaContainer().isRunning()).isTrue();

		String jdbcUrl = jdbcConnectionDetails.getJdbcUrl();
		List<String> bootstrapServers = kafkaConnectionDetails.getBootstrapServers();

		assertThat(jdbcUrl).isEqualTo(TestcontainersConfiguration.postgresContainer().getJdbcUrl());
		assertThat(bootstrapServers)
				.containsExactly(TestcontainersConfiguration.kafkaContainer().getBootstrapServers());
		assertThat(kafkaAdmin.getConfigurationProperties().get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG))
				.isEqualTo(bootstrapServers);

		return new ContextSnapshot(
				context,
				TestcontainersConfiguration.postgresContainer().getContainerId(),
				TestcontainersConfiguration.kafkaContainer().getContainerId(),
				jdbcUrl,
				bootstrapServers
		);
	}

	private record ContextSnapshot(
			ApplicationContext applicationContext,
			String postgresContainerId,
			String kafkaContainerId,
			String jdbcUrl,
			List<String> bootstrapServers
	) {
	}

}
