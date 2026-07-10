CREATE DATABASE IF NOT EXISTS ordersdb;
USE ordersdb;

CREATE TABLE orders (
  id          BIGINT AUTO_INCREMENT PRIMARY KEY,
  customer_id BIGINT        NOT NULL,
  product_id  BIGINT        NOT NULL,
  amount      DECIMAL(10,2) NOT NULL,
  status      VARCHAR(50)   NOT NULL DEFAULT 'PENDING',
  created_at  TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at  TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE fraud_audit (
  id           BIGINT AUTO_INCREMENT PRIMARY KEY,
  order_id     BIGINT        NOT NULL,
  score        DECIMAL(5,4)  NOT NULL,   -- 0.0000 – 1.0000
  flagged      BOOLEAN       NOT NULL DEFAULT FALSE,
  evaluated_at TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (order_id) REFERENCES orders(id)
);

-- Seed data for testing
INSERT INTO orders (customer_id, product_id, amount, status) VALUES
  (1,    101, 29.99,   'PENDING'),
  (2,    202, 9999.00, 'PENDING'),   -- suspicious high amount
  (1,    303, 149.50,  'PENDING'),
  (3,    101, 0.01,    'PENDING'),   -- suspicious low amount
  (5,    505, 74.99,   'PENDING');
