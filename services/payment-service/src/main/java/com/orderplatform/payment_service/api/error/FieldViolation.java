package com.orderplatform.payment_service.api.error;

public record FieldViolation(String field, String message) {
}
