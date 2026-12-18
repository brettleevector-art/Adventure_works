# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Read the Bronze Returns table
# MAGIC

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Returns
returns_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/returns")
)

print("Total Bronze Returns:", returns_bronze.count())

# Inspect actual data types
returns_bronze.printSchema()

# Preview records
display(returns_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Returns

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    to_date,
    concat_ws,
    date_format
)

# Apply Silver transformations
returns_silver = (
    returns_bronze

    # Convert ReturnDate: String -> Date
    .withColumn(
        "ReturnDate",
        to_date(trim(col("ReturnDate")), "M/d/yyyy")
    )

    # Convert foreign keys: String -> Integer
    .withColumn(
        "TerritoryKey",
        col("TerritoryKey").cast("int")
    )

    .withColumn(
        "ProductKey",
        col("ProductKey").cast("int")
    )

    # Convert ReturnQuantity: String -> Integer
    .withColumn(
        "ReturnQuantity",
        col("ReturnQuantity").cast("int")
    )

    # Create unique ReturnLineKey
    .withColumn(
        "ReturnLineKey",
        concat_ws(
            "-",
            date_format(col("ReturnDate"), "yyyyMMdd"),
            col("TerritoryKey").cast("string"),
            col("ProductKey").cast("string")
        )
    )
)

print("Total Silver Returns:", returns_silver.count())

display(returns_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Verify schema

# COMMAND ----------

returns_silver.printSchema()

print("Total rows:", returns_silver.count())

print(
    "Null Return Dates:",
    returns_silver.filter(col("ReturnDate").isNull()).count()
)

print(
    "Null Product Keys:",
    returns_silver.filter(col("ProductKey").isNull()).count()
)

print(
    "Null Territory Keys:",
    returns_silver.filter(col("TerritoryKey").isNull()).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to Silver ADLS

# COMMAND ----------

(
    returns_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_returns")
)

print("Silver Returns successfully saved!")
