-- RAW TABLES

CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_raw.order_items (
    order_item_id STRING,
    order_id STRING,
    product_id STRING,
    quantity INT,
    item_price DOUBLE,
    discount_amount DOUBLE,
    line_total DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;

CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_raw.payments (
    payment_id STRING,
    order_id STRING,
    payment_method STRING,
    payment_status STRING,
    failure_reason STRING,
    payment_timestamp STRING,
    amount_paid DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;

#staging table 
-- STAGING TABLES

CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_staging.order_items_stg (
    order_item_id STRING,
    order_id STRING,
    product_id STRING,
    quantity INT,
    item_price DOUBLE,
    discount_amount DOUBLE,
    line_total DOUBLE,
    item_total DOUBLE
)
STORED AS PARQUET;

CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_staging.payments_stg (
    payment_id STRING,
    order_id STRING,
    payment_method STRING,
    payment_status STRING,
    failure_reason STRING,
    payment_timestamp TIMESTAMP,
    amount_paid DOUBLE,
    is_success INT
)
STORED AS PARQUET;

#orders staging
CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_staging.orders_stg (
    order_id STRING,
    customer_id STRING,
    order_channel STRING,
    store_id STRING,
    order_source STRING,
    order_timestamp TIMESTAMP,
    order_status STRING,
    total_amount DOUBLE,
    payment_id STRING
)
PARTITIONED BY (order_date DATE)
STORED AS PARQUET;

#fact table
CREATE EXTERNAL TABLE scluserlab012_sakil_ahmed_analytics.fact_sales (
    order_id STRING,
    customer_id STRING,
    product_id STRING,
    store_id STRING,
    order_date DATE,
    order_status STRING,
    payment_status STRING,
    payment_method STRING,
    quantity INT,
    gross_amount DOUBLE,
    discount_amount DOUBLE,
    net_amount DOUBLE
)
STORED AS PARQUET;

#analytics queries
-- TOP PRODUCTS
SELECT product_id, SUM(net_amount) AS revenue
FROM scluserlab012_sakil_ahmed_analytics.fact_sales
GROUP BY product_id
ORDER BY revenue DESC
LIMIT 10;

-- TOP CUSTOMERS
SELECT customer_id, SUM(net_amount) AS total_spent
FROM scluserlab012_sakil_ahmed_analytics.fact_sales
GROUP BY customer_id
ORDER BY total_spent DESC
LIMIT 10;

-- PAYMENT ANALYSIS
SELECT payment_method, COUNT(*) AS total_transactions, SUM(net_amount) AS total_revenue
FROM scluserlab012_sakil_ahmed_analytics.fact_sales
GROUP BY payment_method;

-- ORDER STATUS
SELECT order_status, COUNT(*) AS total_orders
FROM scluserlab012_sakil_ahmed_analytics.fact_sales
GROUP BY order_status;

-- MONTHLY REVENUE
SELECT SUBSTR(order_date,1,7) AS month, SUM(net_amount) AS revenue
FROM scluserlab012_sakil_ahmed_analytics.fact_sales
GROUP BY SUBSTR(order_date,1,7)
ORDER BY month;