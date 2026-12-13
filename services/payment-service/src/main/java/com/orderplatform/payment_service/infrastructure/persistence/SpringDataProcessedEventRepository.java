package com.orderplatform.payment_service.infrastructure.persistence;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

interface SpringDataProcessedEventRepository extends JpaRepository<ProcessedEventJpaEntity, UUID> {

}
