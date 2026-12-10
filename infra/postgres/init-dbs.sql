CREATE USER order_user WITH PASSWORD 'order_pass';
CREATE DATABASE orders_db OWNER order_user;

CREATE USER payment_user WITH PASSWORD 'payment_pass';
CREATE DATABASE payments_db OWNER payment_user;