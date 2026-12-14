package com.orderplatform.payment_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.payment_service.infrastructure.outbox.KafkaOutboxEventSender;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxEventSender;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxPoller;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxPollerScheduler;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxProperties;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxRetryPolicy;
import com.orderplatform.payment_service.infrastructure.outbox.OutboxStore;
import com.orderplatform.payment_service.infrastructure.persistence.PostgresOutboxStore;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxConfiguration {

	@Bean
	public PostgresOutboxStore postgresOutboxStore(JdbcClient jdbcClient) {
		return new PostgresOutboxStore(jdbcClient);
	}

	@Bean
	public NewTopic paymentEventsTopic(OutboxProperties properties) {
		return TopicBuilder.name(properties.topic())
				.partitions(properties.topicPartitions())
				.replicas(properties.topicReplicas())
				.build();
	}

	@Bean
	public OutboxEventSender kafkaOutboxEventSender(
			KafkaTemplate<Object, Object> kafkaTemplate,
			OutboxProperties properties
	) {
		return new KafkaOutboxEventSender(kafkaTemplate, properties.sendTimeout());
	}

	@Bean
	public OutboxRetryPolicy outboxRetryPolicy(OutboxProperties properties) {
		return OutboxRetryPolicy.from(properties);
	}

	@Bean
	public OutboxPoller outboxPoller(
			OutboxStore outboxStore,
			OutboxEventSender eventSender,
			OutboxRetryPolicy retryPolicy,
			OutboxProperties properties,
			Clock clock
	) {
		return new OutboxPoller(outboxStore, eventSender, retryPolicy, properties, clock);
	}

	@Configuration(proxyBeanMethods = false)
	@ConditionalOnProperty(name = "payment.outbox.scheduling-enabled", havingValue = "true", matchIfMissing = true)
	static class SchedulingConfiguration {

		@Bean
		OutboxPollerScheduler outboxPollerScheduler(OutboxPoller outboxPoller, OutboxProperties properties) {
			return new OutboxPollerScheduler(outboxPoller, properties.pollInterval());
		}

	}

}