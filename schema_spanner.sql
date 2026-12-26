CREATE TABLE features (
  feature_id INT64 NOT NULL,
  feature_code STRING(32) NOT NULL,
  feature_name STRING(120) NOT NULL,
  software_category STRING(80) NOT NULL,
  feature_description STRING(900) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
) PRIMARY KEY (feature_id);

CREATE UNIQUE INDEX uq_features_code ON features (feature_code);

CREATE TABLE customers (
  customer_id INT64 NOT NULL,
  customer_code STRING(40) NOT NULL,
  company_name STRING(200) NOT NULL,
  contact_name STRING(160) NOT NULL,
  contact_email STRING(254) NOT NULL,
  contact_phone STRING(32) NOT NULL,
  industry STRING(80) NOT NULL,
  company_size STRING(32) NOT NULL,
  country_code STRING(2) NOT NULL,
  state_region STRING(100) NOT NULL,
  city STRING(100) NOT NULL,
  postal_code STRING(20) NOT NULL,
  account_tier STRING(24) NOT NULL,
  account_status STRING(24) NOT NULL,
  credit_limit NUMERIC NOT NULL,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
) PRIMARY KEY (customer_id);

CREATE UNIQUE INDEX uq_customers_code ON customers (customer_code);
CREATE UNIQUE INDEX uq_customers_email ON customers (contact_email);
CREATE INDEX idx_customers_industry ON customers (industry);
CREATE INDEX idx_customers_country_city ON customers (country_code, city);

CREATE TABLE products (
  product_id INT64 NOT NULL,
  feature_id INT64 NOT NULL,
  sku STRING(40) NOT NULL,
  product_name STRING(180) NOT NULL,
  product_description STRING(1200) NOT NULL,
  software_type STRING(60) NOT NULL,
  license_model STRING(40) NOT NULL,
  billing_cycle STRING(24) NOT NULL,
  unit_price NUMERIC NOT NULL,
  currency_code STRING(3) NOT NULL,
  support_level STRING(32) NOT NULL,
  product_status STRING(24) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  CONSTRAINT fk_products_feature FOREIGN KEY (feature_id) REFERENCES features (feature_id),
) PRIMARY KEY (product_id);

CREATE UNIQUE INDEX uq_products_sku ON products (sku);
CREATE INDEX idx_products_feature ON products (feature_id);

CREATE TABLE orders (
  order_id INT64 NOT NULL,
  order_number STRING(40) NOT NULL,
  line_number INT64 NOT NULL,
  customer_id INT64 NOT NULL,
  product_id INT64 NOT NULL,
  quantity INT64 NOT NULL,
  unit_price NUMERIC NOT NULL,
  discount_pct NUMERIC NOT NULL,
  tax_amount NUMERIC NOT NULL,
  total_amount NUMERIC NOT NULL,
  currency_code STRING(3) NOT NULL,
  order_status STRING(24) NOT NULL,
  payment_status STRING(24) NOT NULL,
  payment_method STRING(24) NOT NULL,
  purchase_channel STRING(24) NOT NULL,
  billing_country STRING(2) NOT NULL,
  customer_po_reference STRING(48) NOT NULL,
  order_date TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  order_notes STRING(700) NOT NULL,
  CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers (customer_id),
  CONSTRAINT fk_orders_product FOREIGN KEY (product_id) REFERENCES products (product_id),
) PRIMARY KEY (order_id);

CREATE UNIQUE INDEX uq_orders_number_line ON orders (order_number, line_number);
CREATE INDEX idx_orders_customer ON orders (customer_id);
CREATE INDEX idx_orders_product ON orders (product_id);
CREATE INDEX idx_orders_date ON orders (order_date);
CREATE INDEX idx_orders_status ON orders (order_status);
