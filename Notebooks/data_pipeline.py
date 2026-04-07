#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import SparkSession

spark = SparkSession.builder     .appName("Read Stores Table")     .enableHiveSupport()     .getOrCreate()


# In[2]:


stores_df = spark.table("scluserlab012_sakil_ahmed_raw.stores")

stores_df.show(10)


# In[ ]:


stores_df.printSchema()


# In[ ]:


from pyspark.sql.functions import col, trim, upper, to_date

clean_stores_df = (
    stores_df
    .dropDuplicates(["store_id"])   # remove duplicates
    .withColumn("store_name", trim(col("store_name")))
    .withColumn("city", upper(trim(col("city"))))
    .withColumn("state", upper(trim(col("state"))))
    .withColumn("region", upper(trim(col("region"))))
    .withColumn("opening_date", to_date(col("opening_date"), "yyyy-MM-dd"))
    .filter(col("store_id").isNotNull())
)


# In[ ]:


clean_stores_df.show(10)


# In[ ]:


valid_stores = clean_stores_df.filter(
    (col("store_id").isNotNull()) &
    (col("store_name").isNotNull()) &
    (col("city").isNotNull()) &
    (col("region").isNotNull()) &
    (col("opening_date").isNotNull())
)


# In[ ]:


valid_stores.show(10)


# In[ ]:


valid_stores.write     .mode("overwrite")     .partitionBy("region", "city")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/stores")


# In[ ]:


valid_stores.write     .mode("overwrite")     .partitionBy("region", "city")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/stores")


# In[ ]:


stores_df = spark.table("scluserlab012_sakil_ahmed_staging.stores")
stores_df.show(5)


# In[ ]:


from pyspark.sql.functions import col, trim, upper, to_date

clean_stores_df = (
    stores_df
    .dropDuplicates(["store_id"])
    .withColumn("store_name", trim(col("store_name")))
    .withColumn("city", upper(trim(col("city"))))
    .withColumn("state", upper(trim(col("state"))))
    .withColumn("region", upper(trim(col("region"))))
    .withColumn("opening_date", to_date(col("opening_date"), "yyyy-MM-dd"))
    .filter(col("store_id").isNotNull())
)


# In[ ]:


valid_stores = clean_stores_df.filter(
    (col("store_id").isNotNull()) &
    (col("store_name").isNotNull()) &
    (col("city").isNotNull()) &
    (col("region").isNotNull()) &
    (col("opening_date").isNotNull())
)


# In[ ]:


from pyspark.sql.functions import count

region_summary = valid_stores.groupBy("region")     .agg(count("store_id").alias("total_stores"))

region_summary.show()


# In[ ]:


region_summary.show()


# In[ ]:


region_summary.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/analytics/store_region_summary")


# In[ ]:


region_summary.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/analytics/store_region_summary")

print("WRITE DONE")


# In[ ]:


region_summary.count()


# In[ ]:


#CUSTOMERS TABLE
customers_df = spark.table("scluserlab012_sakil_ahmed_raw.customers")
customers_df.show(5)


# In[ ]:


from pyspark.sql.functions import col, trim, lower

clean_customers_df = (
    customers_df
    .dropDuplicates(["customer_id"])  # remove duplicate users
    .withColumn("first_name", trim(col("first_name")))
    .withColumn("last_name", trim(col("last_name")))
    .withColumn("email", lower(trim(col("email"))))
    .withColumn("city", trim(col("city")))
    .withColumn("state", trim(col("state")))
    .filter(col("customer_id").isNotNull())
)


# In[ ]:


valid_customers = clean_customers_df.filter(
    (col("customer_id").isNotNull()) &
    (col("email").isNotNull())
)


# In[ ]:


valid_customers.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/customers_staging")


# In[ ]:


customers_df.show()


# In[ ]:


customers_stg = spark.table("scluserlab012_sakil_ahmed_staging.customers_stg")
customers_stg.show(5)


# In[ ]:


from pyspark.sql.functions import year, col
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.orderBy("customer_id")

dim_customer = (
    customers_stg
    .withColumn("customer_key", row_number().over(window_spec))
    .withColumn("registration_year", year(col("signup_date")))
)


# In[ ]:


dim_customer_final = dim_customer.select(
    "customer_key",
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "city",
    "state",
    "customer_type",
    "registration_year"
)


# In[ ]:


dim_customer_final.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/analytics/dim_customer")


# In[ ]:


#PRODUCTS TABLE

products_df = spark.table("scluserlab012_sakil_ahmed_raw.products")
products_df.show(5)


# In[ ]:


from pyspark.sql.functions import col, trim, upper

clean_products = (
    products_df
    .dropDuplicates(["product_id"])
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", upper(trim(col("category"))))
    .withColumn("brand", trim(col("brand")))
    .filter(col("product_id").isNotNull())
)


# In[ ]:


clean_products.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/products_staging")


# In[ ]:


from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.orderBy("product_id")

dim_product = clean_products     .withColumn("product_key", row_number().over(window_spec))

dim_product_final = dim_product.select(
    "product_key",
    "product_id",
    "product_name",
    "category",
    "brand",
    "price"
)


# In[ ]:


dim_product_final.write     .mode("overwrite")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/analytics/dim_product")


# In[ ]:


#ORDERS TABLE
orders_df = spark.table("scluserlab012_sakil_ahmed_raw.orders")
orders_df.show(5)


# In[ ]:


# from pyspark.sql.functions import col, to_date, to_timestamp

# clean_orders = (
#     orders_df
#     .dropDuplicates(["order_id"])   # remove duplicate orders
    
#     # Remove invalid orders
#     .filter(col("total_amount") >= 0)
    
#     # Valid statuses only
#     .filter(col("order_status").isin("Placed", "Shipped", "Delivered", "Cancelled"))
    
#     # Convert types
#     .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
#     .withColumn("order_timestamp", to_timestamp(col("order_timestamp")))
    
#     # Remove null dates
#     .filter(col("order_date").isNotNull())
# )


# In[ ]:


clean_orders = clean_orders.withColumn(
    "total_amount",
    col("total_amount")
)


# In[ ]:


clean_orders.show(5)


# In[ ]:


clean_orders.repartition(10).write     .mode("overwrite")     .partitionBy("order_date")     .format("parquet")     .save("/user/scluserlab012/capstone_sakilahmed_12/orders_staging")


# In[ ]:


clean_orders.count()


# In[ ]:


from pyspark.sql.functions import col, to_date, to_timestamp

clean_orders = (
    spark.table("scluserlab012_sakil_ahmed_raw.orders")
    .dropDuplicates(["order_id"])
    .filter(col("total_amount") >= 0)
    .filter(col("order_status").isin("Placed", "Shipped", "Delivered", "Cancelled"))
    .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))
    .withColumn("order_timestamp", to_timestamp(col("order_timestamp")))
    .filter(col("order_date").isNotNull())
)


# In[5]:


df = spark.table("scluserlab012_sakil_ahmed_raw.order_items")
df.show(5)
df.printSchema()


# In[6]:


df = df.dropDuplicates(["order_item_id"])


# In[7]:


df = df.filter(df.quantity > 0)


# In[8]:


from pyspark.sql.functions import col

df = df.filter(
    col("product_id").isNotNull() &
    col("order_id").isNotNull()
)


# In[9]:


from pyspark.sql.functions import expr

df = df.withColumn(
    "item_total",
    expr("quantity * item_price - discount_amount")
)


# In[10]:


df = df.withColumn("quantity", col("quantity").cast("int"))        .withColumn("item_price", col("item_price").cast("double"))        .withColumn("discount_amount", col("discount_amount").cast("double"))


# In[11]:


df.show(10)
df.printSchema()


# In[13]:


df.write     .mode("overwrite")     .parquet("/user/scluserlab012/capstone_sakilahmed_12/order_items_staging")


# In[16]:


#payments table
df = spark.table("scluserlab012_sakil_ahmed_raw.payments")
df.show(5)
df.printSchema()


# In[15]:


df = df.dropDuplicates(["payment_id"])


# In[17]:


from pyspark.sql.functions import col

df = df.filter(
    col("payment_status").isin("Success", "Failed")
)


# In[18]:


from pyspark.sql.functions import when

df = df.withColumn(
    "is_success",
    when(col("payment_status") == "Success", 1).otherwise(0)
)


# In[19]:


df = df.withColumn(
    "failure_reason",
    when(col("payment_status") == "Failed", col("failure_reason"))
    .otherwise(None)
)


# In[20]:


from pyspark.sql.functions import to_timestamp

df = df.withColumn(
    "payment_timestamp",
    to_timestamp("payment_timestamp")
)


# In[21]:


df.show(10)
df.printSchema()


# In[22]:


df.write     .mode("overwrite")     .parquet("/user/scluserlab012/capstone_sakilahmed_12/payments_staging")


# In[24]:


#facts table

orders_df = spark.table("scluserlab012_sakil_ahmed_staging.orders_stg")
items_df = spark.table("scluserlab012_sakil_ahmed_staging.order_items_stg")
payments_df = spark.table("scluserlab012_sakil_ahmed_staging.payments_stg")


# In[25]:


fact_df = orders_df.join(items_df, on="order_id", how="inner")


# In[26]:


fact_df = fact_df.join(payments_df, on="order_id", how="left")


# In[27]:


from pyspark.sql.functions import col

fact_df = fact_df.withColumn(
    "gross_amount",
    col("quantity") * col("item_price")
).withColumn(
    "net_amount",
    col("gross_amount") - col("discount_amount")
)


# In[28]:


fact_df = fact_df.select(
    "order_id",
    "customer_id",
    "product_id",
    "store_id",
    "order_date",
    "order_status",
    "payment_status",
    "payment_method",
    "quantity",
    "gross_amount",
    "discount_amount",
    "net_amount"
)


# In[29]:


fact_df = fact_df.dropDuplicates()


# In[30]:


fact_df.write     .mode("overwrite")     .parquet("/user/scluserlab012/capstone_sakilahmed_12/fact_sales")


# In[ ]:




