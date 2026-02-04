CREATE DATABASE IF NOT EXISTS dw_proj;
USE dw_proj;

SET FOREIGN_KEY_CHECKS = 0;

DROP VIEW IF EXISTS store_quarterly_sales;
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_time;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS dim_supplier;

-- Dimension: customer
CREATE TABLE IF NOT EXISTS dim_customer (
  customer_id VARCHAR(64) NOT NULL PRIMARY KEY,
  gender VARCHAR(4),
  age_group VARCHAR(16),
  occupation VARCHAR(64),
  city_category VARCHAR(8),
  stay_in_current_city_years INT,
  marital_status INT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimension: store (parent for dim_product.store_id)
CREATE TABLE IF NOT EXISTS dim_store (
  store_id INT NOT NULL PRIMARY KEY,
  store_name VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimension: supplier (parent for dim_product.supplier_id)
CREATE TABLE IF NOT EXISTS dim_supplier (
  supplier_id INT NOT NULL PRIMARY KEY,
  supplier_name VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimension: product (child of store and supplier)
CREATE TABLE IF NOT EXISTS dim_product (
  product_id VARCHAR(64) NOT NULL PRIMARY KEY,
  product_category VARCHAR(128),
  price DECIMAL(12,2),
  store_id INT,
  supplier_id INT,
  store_name VARCHAR(255),
  supplier_name VARCHAR(255),
  CONSTRAINT fk_prod_store FOREIGN KEY (store_id) REFERENCES dim_store(store_id),
  CONSTRAINT fk_prod_supplier FOREIGN KEY (supplier_id) REFERENCES dim_supplier(supplier_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Dimension: time (granular to date)
CREATE TABLE IF NOT EXISTS dim_time (
  time_id DATE NOT NULL PRIMARY KEY,
  date DATE,
  year INT,
  quarter INT,
  month INT,
  day INT,
  weekday INT,
  is_weekend TINYINT,
  season VARCHAR(16)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Fact table: sales (one row per order line)
CREATE TABLE IF NOT EXISTS fact_sales (
  sale_id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
  order_id VARCHAR(64),
  product_id VARCHAR(64),
  customer_id VARCHAR(64),
  store_id INT,
  supplier_id INT,
  time_id DATE,
  quantity INT,
  unit_price DECIMAL(12,2),
  revenue DECIMAL(14,2),
  original_txn_ts DATETIME,
  loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT fk_fact_product FOREIGN KEY (product_id) REFERENCES dim_product(product_id),
  CONSTRAINT fk_fact_customer FOREIGN KEY (customer_id) REFERENCES dim_customer(customer_id),
  CONSTRAINT fk_fact_time FOREIGN KEY (time_id) REFERENCES dim_time(time_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Indexes for performance (create if not exists semantics handled by MySQL automatically)
CREATE INDEX idx_fact_time ON fact_sales(time_id);
CREATE INDEX idx_fact_product ON fact_sales(product_id);
CREATE INDEX idx_fact_customer ON fact_sales(customer_id);
CREATE INDEX idx_fact_store ON fact_sales(store_id);
CREATE INDEX idx_fact_supplier ON fact_sales(supplier_id);

create view STORE_QUARTERLY_SALES as
select coalesce(s.store_name, 'Unknown') as store_name, t.year, t.quarter, sum(f.revenue) as total_revenue
from fact_sales f
left join dim_store s on f.store_id = s.store_id
left join dim_time t on f.time_id = t.time_id
group by s.store_name, t.year, t.quarter
order by s.store_name;

SET FOREIGN_KEY_CHECKS = 1;
