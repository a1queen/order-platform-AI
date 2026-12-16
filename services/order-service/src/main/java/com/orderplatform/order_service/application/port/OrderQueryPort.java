package com.orderplatform.order_service.application.port;

import com.orderplatform.order_service.application.OrderListQuery;
import com.orderplatform.order_service.application.OrderPage;

public interface OrderQueryPort {

	OrderPage findPage(OrderListQuery query);

}