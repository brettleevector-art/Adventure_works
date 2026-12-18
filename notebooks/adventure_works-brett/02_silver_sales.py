# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Read Bronze Sales data

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    to_date,
    concat_ws
)

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Delta tables
sales_15 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2015")
)

sales_16 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2016")
)

sales_17 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2017")
)

print("2015:", sales_15.count())
print("2016:", sales_16.count())
print("2017:", sales_17.count())

display(sales_15.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Combine and transform Sales

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    to_date,
    concat_ws
)

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"


# 1. Read Bronze Sales datasets
sales_15 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2015")
)

sales_16 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2016")
)

sales_17 = (
    spark.read.format("delta")
    .load(f"{BRONZE_PATH}/sales_2017")
)


# 2. Combine all three years
sales = (
    sales_15
    .unionByName(sales_16)
    .unionByName(sales_17)
)


# 3. Apply Silver transformations
sales_silver = (
    sales

    # Convert dates from String to DateType
    .withColumn(
        "OrderDate",
        to_date(col("OrderDate"), "M/d/yyyy")
    )

    .withColumn(
        "StockDate",
        to_date(col("StockDate"), "M/d/yyyy")
    )

    # Convert numeric columns from String to IntegerType
    .withColumn(
        "ProductKey",
        col("ProductKey").cast("int")
    )

    .withColumn(
        "CustomerKey",
        col("CustomerKey").cast("int")
    )

    .withColumn(
        "TerritoryKey",
        col("TerritoryKey").cast("int")
    )

    .withColumn(
        "OrderLineItem",
        col("OrderLineItem").cast("int")
    )

    .withColumn(
        "OrderQuantity",
        col("OrderQuantity").cast("int")
    )

    # Create unique Sales Order Line Key
    .withColumn(
        "SalesOrderLineKey",
        concat_ws(
            "-",
            col("OrderNumber"),
            col("OrderLineItem").cast("string")
        )
    )

    # Remove duplicate sales order lines
    .dropDuplicates(["SalesOrderLineKey"])
)


# 4. Display results
print("Total Silver Sales:", sales_silver.count())

display(sales_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    sales_silver.write
    .format("delta")
    .mode("overwrite")
    .save(f"{SILVER_PATH}/silver_sales")
)

print("Silver Sales successfully saved!")

# COMMAND ----------

print("Total rows:", sales_silver.count())

sales_silver.printSchema()

# COMMAND ----------

(
    sales_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_sales")
)

print("Silver Sales successfully saved!")

# COMMAND ----------

sales_silver.printSchema()

print("Total rows:", sales_silver.count())

print(
    "Null Product Keys:",
    sales_silver.filter(col("ProductKey").isNull()).count()
)

print(
    "Null Customer Keys:",
    sales_silver.filter(col("CustomerKey").isNull()).count()
)

print(
    "Null Territory Keys:",
    sales_silver.filter(col("TerritoryKey").isNull()).count()
)
