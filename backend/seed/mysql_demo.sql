-- Demo seed schema matching the 4 project tables: features, customers, products, orders.
CREATE DATABASE IF NOT EXISTS thales;
USE thales;

CREATE TABLE features (
    feature_id BIGINT NOT NULL AUTO_INCREMENT,
    code VARCHAR(64) NOT NULL,
    name VARCHAR(150) NOT NULL,
    enabled TINYINT(1) NOT NULL DEFAULT 1,
    config JSON NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (feature_id),
    UNIQUE KEY uq_features_code (code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE customers (
    customer_id BIGINT NOT NULL AUTO_INCREMENT,
    email VARCHAR(255) NOT NULL,
    full_name VARCHAR(200) NOT NULL,
    tier ENUM('standard', 'gold', 'enterprise') NOT NULL DEFAULT 'standard',
    credit_limit DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (customer_id),
    UNIQUE KEY uq_customers_email (email),
    KEY idx_customers_tier (tier)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE products (
    product_id BIGINT NOT NULL AUTO_INCREMENT,
    sku VARCHAR(64) NOT NULL,
    name VARCHAR(200) NOT NULL,
    feature_id BIGINT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    stock_qty INT NOT NULL DEFAULT 0,
    active TINYINT(1) NOT NULL DEFAULT 1,
    PRIMARY KEY (product_id),
    UNIQUE KEY uq_products_sku (sku),
    KEY idx_products_feature (feature_id),
    CONSTRAINT fk_products_feature FOREIGN KEY (feature_id) REFERENCES features (feature_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE orders (
    order_id BIGINT NOT NULL AUTO_INCREMENT,
    customer_id BIGINT NOT NULL,
    product_id BIGINT NOT NULL,
    quantity INT NOT NULL,
    total_amount DECIMAL(12,2) NOT NULL,
    status ENUM('pending', 'paid', 'shipped', 'cancelled') NOT NULL DEFAULT 'pending',
    ordered_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id),
    KEY idx_orders_customer (customer_id),
    KEY idx_orders_product (product_id),
    KEY idx_orders_status (status),
    CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
    CONSTRAINT fk_orders_product FOREIGN KEY (product_id) REFERENCES products (product_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO features (code, name, enabled, config) VALUES
  ('F01', 'Cloud Encryption', 1, '{"algo":"AES-256"}'),
  ('F02', 'HSM Key Vault', 1, '{"fips":true}'),
  ('F03', 'Zero Trust Access', 1, '{"mfa":"required"}'),
  ('F04', 'Audit Telemetry', 1, '{"retention_days":365}');

INSERT INTO customers (email, full_name, tier, credit_limit) VALUES
  ('alice@thales-demo.test', 'Alice Sharma', 'enterprise', 250000.00),
  ('bob@thales-demo.test', 'Bob Verma', 'gold', 75000.00),
  ('carol@thales-demo.test', 'Carol Singh', 'standard', 15000.00),
  ('david@thales-demo.test', 'David Patel', 'enterprise', 500000.00);

INSERT INTO products (sku, name, feature_id, unit_price, stock_qty) VALUES
  ('SKU-100', 'CipherTrust Manager', 1, 1499.50, 50),
  ('SKU-200', 'Luna Network HSM', 2, 4999.00, 20),
  ('SKU-300', 'SafeNet Trusted Access', 3, 299.99, 200),
  ('SKU-400', 'Telemetry Collector', 4, 499.00, 100);

INSERT INTO orders (customer_id, product_id, quantity, total_amount, status) VALUES
  (1, 1, 2, 2999.00, 'paid'),
  (1, 2, 1, 4999.00, 'shipped'),
  (2, 3, 10, 2999.90, 'paid'),
  (3, 4, 1, 499.00, 'pending'),
  (4, 2, 3, 14997.00, 'shipped'),
  (2, 1, 1, 1499.50, 'cancelled');
