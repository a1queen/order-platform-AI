package com.orderplatform.order_service.infrastructure.config;

import java.time.Clock;

import com.orderplatform.order_service.infrastructure.outbox.KafkaOutboxEventSender;
import com.orderplatform.order_service.infrastructure.outbox.OutboxEventSender;
import com.orderplatform.order_service.infrastructure.outbox.OutboxPoller;
import com.orderplatform.order_service.infrastructure.outbox.OutboxPollerScheduler;
import com.orderplatform.order_service.infrastructure.outbox.OutboxProperties;
import com.orderplatform.order_service.infrastructure.outbox.OutboxRetryPolicy;
import com.orderplatform.order_service.infrastructure.outbox.OutboxStore;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(OutboxProperties.class)
class OutboxConfiguration {

	@Bean
	NewTopic orderEventsTopic(OutboxProperties properties) {
		return TopicBuilder.name(properties.topic())
				.partitions(properties.topicPartitions())
				.replicas(1)
				.build();
	}

	@Bean
	@ConditionalOnMissingBean(OutboxEventSender.class)
	OutboxEventSender kafkaOutboxEventSender(
			KafkaTemplate<String, String> kafkaTemplate,
			OutboxProperties properties
	) {
		return new KafkaOutboxEventSender(kafkaTemplate, properties.sendTimeout());
	}

	@Bean
	OutboxRetryPolicy outboxRetryPolicy(OutboxProperties properties) {
		return OutboxRetryPolicy.from(properties);
	}

	@Bean
	OutboxPoller outboxPoller(
			OutboxStore outboxStore,
			OutboxEventSender outboxEventSender,
			OutboxRetryPolicy outboxRetryPolicy,
			OutboxProperties properties,
			Clock clock
	) {
		return new OutboxPoller(outboxStore, outboxEventSender, outboxRetryPolicy, properties, clock);
	}

	@Configuration(proxyBeanMethods = false)
	@EnableScheduling
	@ConditionalOnProperty(name = "order.outbox.scheduling-enabled", havingValue = "true", matchIfMissing = true)
	static class OutboxSchedulingConfiguration {

		@Bean
		OutboxPollerScheduler outboxPollerScheduler(OutboxPoller outboxPoller) {
			return new OutboxPollerScheduler(outboxPoller);
		}

	}

}
