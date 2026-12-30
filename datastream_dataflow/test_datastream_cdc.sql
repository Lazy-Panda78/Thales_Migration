-- Live Datastream + Dataflow -> Cloud Spanner CDC verification queries.
-- Run each statement in Cloud SQL Studio (database: b2b_software_migration)
-- and verify in Spanner Studio (b2b_software_migration).

-- 1. INSERT
INSERT INTO customers (
  customer_id, customer_code, company_name, contact_name, contact_email,
  contact_phone, industry, company_size, country_code, state_region,
  city, postal_code, account_tier, account_status, credit_limit,
  created_at, updated_at
) VALUES (
  9999998, 'B2B-DS-TEST', 'Datastream Demo Corp', 'CDC Tester', 'ds-test@example-biz.com',
  '+91-8888888888', 'Information Technology', '51-200', 'IN', 'Maharashtra',
  'Mumbai', '400001', 'ENTERPRISE', 'ACTIVE', 600000.00, NOW(), NOW()
);

-- 2. UPDATE
UPDATE customers
SET city = 'Hyderabad', credit_limit = 850000.00, updated_at = NOW()
WHERE customer_id = 9999998;

-- 3. DELETE
DELETE FROM customers WHERE customer_id = 9999998;
