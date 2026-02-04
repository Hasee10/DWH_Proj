# Data Warehousing & Hybrid Join Project

## Project Overview

This project implements a **Near-Real-Time Data Warehouse** using a custom **Hybrid Join** algorithm. It processes transactional data streams, joins them with disk-based master data partitions, and loads the enriched data into a MySQL Star Schema.

## 1\. Prerequisites

Before running the project, ensure you have the following installed:

  * **Python 3.x**
  * **MySQL Server** (running on `localhost:3306`)
  * **Python Libraries:**
    Run the following command in your terminal to install the required driver:
    ```bash
    pip install pymysql
    ```

## 2\. Data Preparation (Important)

Your source code requires **CSV** files, but your folder contains Excel (`.xlsx`) files.

1.  Open `customer_master_data.xlsx`, `product_master_data.xlsx`, and `transactional_data.xlsx`.
2.  **Save As** -\> **CSV (Comma delimited)**.
3.  Ensure the files are named exactly:
      * `customer_master_data.csv`
      * `product_master_data.csv`
      * `transactional_data.csv`
4.  Place these CSV files in the same directory as your Python scripts.

## 3\. Database Configuration

The scripts are currently hardcoded to use the following MySQL credentials:

  * **User:** `root`
  * **Password:** `123456`
  * **Database:** `dw_proj`

**If your MySQL password is different:**

1.  Open `loading.py` (Line 69).
2.  Open `hybrid-join.py` (Line 428).
3.  Update the `'password'` field to match your local MySQL setup.

-----

## 4\. Execution Steps

Run the following commands in your terminal (Command Prompt, PowerShell, or Terminal) from the project directory.

### Step 1: Initialize Database & Load Master Data

This script creates the `dw_proj` database, executes the `dw.sql` schema, and loads the master data into raw staging tables.

```bash
python loading.py --customers customer_master_data.csv --products product_master_data.csv
```

  * **Expected Output:** `[loading] All done. Master data loaded into MySQL DB and DW schema created.`

### Step 2: Run the Hybrid Join Algorithm (ETL)

This script simulates a data stream, performs the in-memory hybrid join, and populates the Star Schema (`fact_sales` and dimension tables).

```bash
python hybrid-join.py --transactions transactional_data.csv --customers customer_master_data.csv --products product_master_data.csv
```

  * **Note:** You can adjust performance using flags like `--batch 1000` or `--hS 20000`, but the defaults are sufficient.
  * **Expected Output:** `[worker] Done. Processed X enriched fact rows...`

### Step 3: Run Analytical Queries

Once the data is loaded, execute your SQL queries to analyze the results.

1.  Open your MySQL Client (Workbench, DBeaver, or Command Line).
2.  Open the file `queries.sql`.
3.  Run the script against the `dw_proj` database to view your OLAP results (Drill-down, Roll-up, Slice/Dice).

-----

## Troubleshooting

  * **"File not found":** Ensure your terminal is currently pointing to the project folder (use `cd path/to/folder`).
  * **"Access denied for user 'root'":** You did not update the password in the Python files to match your MySQL server password.
  * **"Unknown column":** Ensure your CSV headers match the keys expected in the Python `DictReader` (e.g., `Product_ID`, `Customer_ID`).