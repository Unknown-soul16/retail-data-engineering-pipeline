# 🛒 Retail Data Engineering Pipeline

An end-to-end data engineering pipeline built using **PySpark, Hive, and HDFS** to transform raw retail data into analytics-ready insights.

---

## 📌 Project Overview

This project demonstrates how raw transactional data can be processed through multiple layers (RAW → STAGING → ANALYTICS) to generate meaningful business insights.

The pipeline handles data ingestion, cleaning, transformation, and aggregation for decision-making.

---

## 🏗️ Architecture


RAW (CSV / HDFS / Hive External Tables)
        ↓
STAGING (PySpark Cleaning + Parquet)
        ↓
FACT TABLE (Joins + Business Logic)
        ↓
ANALYTICS (SQL Queries)


---

## ⚙️ Tech Stack

* **PySpark** – Data processing & transformation
* **Hive** – SQL-based querying
* **HDFS** – Distributed storage
* **Jupyter Notebook** – Development environment

---

## 🔄 Data Pipeline Steps

### 1️⃣ RAW Layer

* Data stored in HDFS
* External Hive tables created
* No transformation applied

---

### 2️⃣ STAGING Layer (PySpark)

* Removed duplicates
* Handled null values
* Validated business rules
* Converted datatypes
* Created derived columns

Data stored in **Parquet format** for optimization

---

### 3️⃣ FACT Table Creation

Combined:

* Orders
* Order Items
* Payments

Derived metrics:

* **Gross Amount = Quantity × Item Price**
* **Net Amount = Gross - Discount**

---

## 📊 Analytics Performed

### 🔝 Top Products by Revenue

Identifies best-performing products

### 👤 Top Customers

Finds high-value customers

### 🏬 Top Stores

Analyzes store performance

### 📦 Order Status Distribution

Tracks delivery pipeline

### 💳 Payment Method Analysis

Understands transaction behavior

---

## 📁 Project Structure


retail-data-engineering-pipeline/
│
├── notebooks/
│   ├── data_pipeline.ipynb
│   ├── data_pipeline.py
│
├── data/
│   ├── fact_sales_sample.csv
│
├── sql/
│   ├── analytics_project.sql
│
├── output/
│   ├── top_products_by_revenue.png
│   ├── top_customers_by_spending.png
│   ├── top_stores_by_revenue.png
│   ├── order_status_distribution.png
│   ├── payment_method_analysis.png


---

## 📌 Sample Output

Sample dataset included:
`data/fact_sales_sample.csv`

---

## 🚀 Key Learnings

* Built an end-to-end data pipeline
* Worked with distributed storage (HDFS)
* Performed large-scale data processing using PySpark
* Designed a fact table for analytics
* Generated business insights using Hive SQL

---

## 🎯 Future Improvements

* Add **dimension tables (Star Schema)**
* Build **interactive dashboard (Power BI / Streamlit)**
* Implement **data quality checks**
* Automate pipeline using **Airflow**

---

## 👤 Author

**Shahana Begum**

---

## ⭐ If you found this useful, consider giving it a star!

