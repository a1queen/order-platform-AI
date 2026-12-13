package com.orderplatform.payment_service.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

interface SpringDataPaymentRepository extends JpaRepository<PaymentJpaEntity, UUID> {

	Optional<PaymentJpaEntity> findByOrderId(UUID orderId);

	boolean existsByOrderId(UUID orderId);

}
