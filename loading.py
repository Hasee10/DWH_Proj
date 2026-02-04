"""
loading.py (MySQL via PyMySQL)

Bootstraps the MySQL Data Warehouse:
- Asks for MySQL connection info (host,user,password,database)
- Executes dw.sql to create star-schema
- Loads customer_master_data.csv and product_master_data.csv into staging raw tables

Usage:
    python loading.py --customers PATH_TO/customer_master_data.csv \
                      --products PATH_TO/product_master_data.csv

Requires:
    pip install pymysql
"""

import argparse
import csv
import pymysql
import os
import sys
import getpass


# Splits a SQL file into individual executable statements.
# It uses a simple semicolon-based split, suitable for controlled SQL files,
# ignoring comments and empty lines.
def split_sql_statements(sql_text):
    statements = []
    cur = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith('--'):
            continue
        cur.append(line)
        if stripped.endswith(';'):
            statements.append('\n'.join(cur))
            cur = []
    if cur:
        statements.append('\n'.join(cur))
    return statements


# Reads a .sql file, splits it using the helper above,
# and executes each statement against the MySQL connection.
# It commits changes and continues even if a particular statement fails.
def execute_sql_file(conn, filepath):
    with open(filepath, 'r', encoding='utf-8') as f:
        sql = f.read()
    cur = conn.cursor()
    statements = split_sql_statements(sql)
    for stmt in statements:
        try:
            cur.execute(stmt)
        except Exception as e:
            print(f"[execute_sql_file] Warning executing statement: {e}")
    conn.commit()
    cur.close()


# Establishes a MySQL connection with preset defaults,
# ensures the target database exists, and selects it.
def connect_mysql_interactive():
    host = 'localhost'
    port = 3306
    user = 'root'
    pwd = '123456'
    database = 'dw_proj'

    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=pwd,
        autocommit=True
    )

    cur = conn.cursor()
    cur.execute(
        f"CREATE DATABASE IF NOT EXISTS `{database}` "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
    )

    conn.select_db(database)
    print(f"Connected to MySQL at {host}:{port}, using database `{database}`.")
    return conn


# Creates the staging/raw tables for customers and products.
# These tables directly store the CSV data before transformation.
def create_staging_tables(conn):
    cur = conn.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS customer_master_data_raw (
      Customer_ID VARCHAR(64) PRIMARY KEY,
      Gender VARCHAR(16),
      Age VARCHAR(32),
      Occupation VARCHAR(64),
      City_Category VARCHAR(8),
      Stay_In_Current_City_Years VARCHAR(8),
      Marital_Status VARCHAR(8)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """)
    cur.execute("""
    CREATE TABLE IF NOT EXISTS product_master_data_raw (
      Product_ID VARCHAR(64) PRIMARY KEY,
      Product_Category VARCHAR(128),
      `price$` DECIMAL(12,2),
      storeID INT,
      supplierID INT,
      storeName VARCHAR(255),
      supplierName VARCHAR(255)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """)
    conn.commit()
    cur.close()


# Loads a CSV file into a MySQL table using batch inserts.
# Uses DictReader to map CSV columns, applies ON DUPLICATE KEY UPDATE,
# and commits data in fixed-size batches.
def load_csv_to_table(conn, csv_path, table_name, columns):
    print(f"[loading] Loading {csv_path} -> {table_name}")
    cur = conn.cursor()
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        values = []
        for row in reader:
            vals = [row.get(col, None) for col in columns]
            values.append(vals)
    placeholders = ','.join(['%s'] * len(columns))
    cols_sql = ','.join([f"`{c}`" for c in columns])
    update_clause = ','.join([f"`{c}`=VALUES(`{c}`)" for c in columns])
    insert_sql = f"INSERT INTO {table_name} ({cols_sql}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {update_clause}"
    batch = 500
    for i in range(0, len(values), batch):
        batch_vals = values[i:i+batch]
        cur.executemany(insert_sql, batch_vals)
        conn.commit()
    cur.close()
    print(f"[loading] Done loading {len(values)} rows into {table_name}.")


# Main entry point:
# - Parses arguments
# - Connects to MySQL and runs DW schema creation
# - Creates staging tables
# - Loads customer and product CSV files into staging tables
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--customers', required=True, help='Path to customer_master_data.csv')
    parser.add_argument('--products', required=True, help='Path to product_master_data.csv')
    args = parser.parse_args()

    if not os.path.exists('dw.sql'):
        print("Error: dw.sql not found in current directory.")
        sys.exit(1)

    conn = connect_mysql_interactive()
    print("[loading] Executing dw.sql to create DW tables...")
    execute_sql_file(conn, 'dw.sql')
    create_staging_tables(conn)

    customer_cols = ['Customer_ID','Gender','Age','Occupation','City_Category','Stay_In_Current_City_Years','Marital_Status']
    product_cols = ['Product_ID','Product_Category','price$','storeID','supplierID','storeName','supplierName']

    load_csv_to_table(conn, args.customers, 'customer_master_data_raw', customer_cols)
    load_csv_to_table(conn, args.products, 'product_master_data_raw', product_cols)

    conn.close()
    print("[loading] All done. Master data loaded into MySQL DB and DW schema created.")


if __name__ == '__main__':
    main()
