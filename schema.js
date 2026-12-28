const statements = [
  "CREATE TABLE customers (\n  customer_id INT64 NOT NULL,\n  customer_code STRING(40) NOT NULL,\n  company_name STRING(200) NOT NULL,\n  contact_name STRING(160) NOT NULL,\n  contact_email STRING(254) NOT NULL,\n  contact_phone STRING(32) NOT NULL,\n  industry STRING(80) NOT NULL,\n  company_size STRING(32) NOT NULL,\n  country_code STRING(2) NOT NULL,\n  state_region STRING(100) NOT NULL,\n  city STRING(100) NOT NULL,\n  postal_code STRING(20) NOT NULL,\n  account_tier STRING(24) NOT NULL,\n  account_status STRING(24) NOT NULL,\n  credit_limit NUMERIC NOT NULL,\n  created_at TIMESTAMP NOT NULL,\n  updated_at TIMESTAMP NOT NULL,\n) PRIMARY KEY(customer_id)",
  "CREATE INDEX idx_customers_country_city ON customers(country_code, city)",
  "CREATE INDEX idx_customers_industry ON customers(industry)",
  "CREATE UNIQUE INDEX uq_customers_code ON customers(customer_code)",
  "CREATE UNIQUE INDEX uq_customers_email ON customers(contact_email)",
  "CREATE TABLE features (\n  feature_id INT64 NOT NULL,\n  feature_code STRING(32) NOT NULL,\n  feature_name STRING(120) NOT NULL,\n  software_category STRING(80) NOT NULL,\n  feature_description STRING(900) NOT NULL,\n  created_at TIMESTAMP NOT NULL,\n  updated_at TIMESTAMP NOT NULL,\n) PRIMARY KEY(feature_id)",
  "CREATE UNIQUE INDEX uq_features_code ON features(feature_code)",
  "CREATE TABLE orders (\n  order_id INT64 NOT NULL,\n  order_number STRING(40) NOT NULL,\n  line_number INT64 NOT NULL,\n  customer_id INT64 NOT NULL,\n  product_id INT64 NOT NULL,\n  quantity INT64 NOT NULL,\n  unit_price NUMERIC NOT NULL,\n  discount_pct NUMERIC NOT NULL,\n  tax_amount NUMERIC NOT NULL,\n  total_amount NUMERIC NOT NULL,\n  currency_code STRING(3) NOT NULL,\n  order_status STRING(24) NOT NULL,\n  payment_status STRING(24) NOT NULL,\n  payment_method STRING(24) NOT NULL,\n  purchase_channel STRING(24) NOT NULL,\n  billing_country STRING(2) NOT NULL,\n  customer_po_reference STRING(48) NOT NULL,\n  order_date TIMESTAMP NOT NULL,\n  updated_at TIMESTAMP NOT NULL,\n  order_notes STRING(700) NOT NULL,\n  CONSTRAINT fk_orders_customer FOREIGN KEY(customer_id) REFERENCES customers(customer_id),\n) PRIMARY KEY(order_id)",
  "CREATE INDEX idx_orders_customer ON orders(customer_id)",
  "CREATE INDEX idx_orders_date ON orders(order_date)",
  "CREATE INDEX idx_orders_product ON orders(product_id)",
  "CREATE INDEX idx_orders_status ON orders(order_status)",
  "CREATE UNIQUE INDEX uq_orders_number_line ON orders(order_number, line_number)",
  "CREATE TABLE products (\n  product_id INT64 NOT NULL,\n  feature_id INT64 NOT NULL,\n  sku STRING(40) NOT NULL,\n  product_name STRING(180) NOT NULL,\n  product_description STRING(1200) NOT NULL,\n  software_type STRING(60) NOT NULL,\n  license_model STRING(40) NOT NULL,\n  billing_cycle STRING(24) NOT NULL,\n  unit_price NUMERIC NOT NULL,\n  currency_code STRING(3) NOT NULL,\n  support_level STRING(32) NOT NULL,\n  product_status STRING(24) NOT NULL,\n  created_at TIMESTAMP NOT NULL,\n  updated_at TIMESTAMP NOT NULL,\n  CONSTRAINT fk_products_feature FOREIGN KEY(feature_id) REFERENCES features(feature_id),\n) PRIMARY KEY(product_id)",
  "ALTER TABLE orders ADD CONSTRAINT fk_orders_product FOREIGN KEY(product_id) REFERENCES products(product_id)",
  "CREATE INDEX idx_products_feature ON products(feature_id)",
  "CREATE UNIQUE INDEX uq_products_sku ON products(sku)"
];
