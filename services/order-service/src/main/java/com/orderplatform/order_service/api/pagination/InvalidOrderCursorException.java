package com.orderplatform.order_service.api.pagination;

public final class InvalidOrderCursorException extends RuntimeException {

	public InvalidOrderCursorException() {
		super("The cursor is invalid.");
	}

}