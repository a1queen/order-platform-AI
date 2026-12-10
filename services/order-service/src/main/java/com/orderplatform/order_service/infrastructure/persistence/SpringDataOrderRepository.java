package com.orderplatform.order_service.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

interface SpringDataOrderRepository extends JpaRepository<OrderJpaEntity, UUID> {

	@Override
	@EntityGraph(attributePaths = "items")
	Optional<OrderJpaEntity> findById(UUID id);

	@EntityGraph(attributePaths = "items")
	Optional<OrderJpaEntity> findByIdempotencyKey(String idempotencyKey);

}
