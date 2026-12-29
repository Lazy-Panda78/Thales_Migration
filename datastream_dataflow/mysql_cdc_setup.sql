-- Schema for temporary Cloud SQL MySQL 8.0 CDC source (matches target b2b_software_migration).
-- Run this against the Cloud SQL instance before starting Datastream CDC.

CREATE DATABASE IF NOT EXISTS `b2b_software_migration`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;

USE `b2b_software_migration`;

CREATE TABLE IF NOT EXISTS `features` (
  `feature_id` bigint NOT NULL,
  `feature_code` varchar(32) NOT NULL,
  `feature_name` varchar(120) NOT NULL,
  `software_category` varchar(80) NOT NULL,
  `feature_description` varchar(900) NOT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`feature_id`),
  UNIQUE KEY `uq_features_code` (`feature_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `customers` (
  `customer_id` bigint NOT NULL,
  `customer_code` varchar(40) NOT NULL,
  `company_name` varchar(200) NOT NULL,
  `contact_name` varchar(160) NOT NULL,
  `contact_email` varchar(254) NOT NULL,
  `contact_phone` varchar(32) NOT NULL,
  `industry` varchar(80) NOT NULL,
  `company_size` varchar(32) NOT NULL,
  `country_code` char(2) NOT NULL,
  `state_region` varchar(100) NOT NULL,
  `city` varchar(100) NOT NULL,
  `postal_code` varchar(20) NOT NULL,
  `account_tier` varchar(24) NOT NULL,
  `account_status` varchar(24) NOT NULL,
  `credit_limit` decimal(14,2) NOT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`customer_id`),
  UNIQUE KEY `uq_customers_code` (`customer_code`),
  UNIQUE KEY `uq_customers_email` (`contact_email`),
  KEY `idx_customers_industry` (`industry`),
  KEY `idx_customers_country_city` (`country_code`, `city`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `products` (
  `product_id` bigint NOT NULL,
  `feature_id` bigint NOT NULL,
  `sku` varchar(40) NOT NULL,
  `product_name` varchar(180) NOT NULL,
  `product_description` varchar(1200) NOT NULL,
  `software_type` varchar(60) NOT NULL,
  `license_model` varchar(40) NOT NULL,
  `billing_cycle` varchar(24) NOT NULL,
  `unit_price` decimal(12,2) NOT NULL,
  `currency_code` char(3) NOT NULL,
  `support_level` varchar(32) NOT NULL,
  `product_status` varchar(24) NOT NULL,
  `created_at` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  PRIMARY KEY (`product_id`),
  UNIQUE KEY `uq_products_sku` (`sku`),
  KEY `idx_products_feature` (`feature_id`),
  CONSTRAINT `fk_products_feature` FOREIGN KEY (`feature_id`) REFERENCES `features` (`feature_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS `orders` (
  `order_id` bigint NOT NULL,
  `order_number` varchar(40) NOT NULL,
  `line_number` smallint NOT NULL,
  `customer_id` bigint NOT NULL,
  `product_id` bigint NOT NULL,
  `quantity` int NOT NULL,
  `unit_price` decimal(12,2) NOT NULL,
  `discount_pct` decimal(5,2) NOT NULL,
  `tax_amount` decimal(12,2) NOT NULL,
  `total_amount` decimal(14,2) NOT NULL,
  `currency_code` char(3) NOT NULL,
  `order_status` varchar(24) NOT NULL,
  `payment_status` varchar(24) NOT NULL,
  `payment_method` varchar(24) NOT NULL,
  `purchase_channel` varchar(24) NOT NULL,
  `billing_country` char(2) NOT NULL,
  `customer_po_reference` varchar(48) NOT NULL,
  `order_date` datetime NOT NULL,
  `updated_at` datetime NOT NULL,
  `order_notes` varchar(700) NOT NULL,
  PRIMARY KEY (`order_id`),
  UNIQUE KEY `uq_orders_number_line` (`order_number`, `line_number`),
  KEY `idx_orders_customer` (`customer_id`),
  KEY `idx_orders_product` (`product_id`),
  KEY `idx_orders_date` (`order_date`),
  KEY `idx_orders_status` (`order_status`),
  CONSTRAINT `fk_orders_customer` FOREIGN KEY (`customer_id`) REFERENCES `customers` (`customer_id`),
  CONSTRAINT `fk_orders_product` FOREIGN KEY (`product_id`) REFERENCES `products` (`product_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
