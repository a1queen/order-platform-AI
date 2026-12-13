/**
 * Inbound HTTP API adapter layer: REST controllers ({@code GET /api/v1/payments/{orderId}}),
 * immutable response DTO {@code record}s, and HTTP error translation.
 * <p>
 * Isolated from {@code infrastructure}, Jakarta Persistence, Spring JDBC, and Kafka types.
 */
package com.orderplatform.payment_service.api;
