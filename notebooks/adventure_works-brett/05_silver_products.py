# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Read Bronze Products

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Products
products_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/products")
)

print("Total Bronze Products:", products_bronze.count())

# Inspect actual data types
products_bronze.printSchema()

# Preview records
display(products_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Products transformation

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    when,
    lit
)

from pyspark.sql.types import DecimalType

# Apply Silver transformations
products_silver = (
    products_bronze

    # Convert product keys: String -> Integer
    .withColumn(
        "ProductKey",
        col("ProductKey").cast("int")
    )

    .withColumn(
        "ProductSubcategoryKey",
        col("ProductSubcategoryKey").cast("int")
    )

    # Convert costs and prices: String -> Decimal
    .withColumn(
        "ProductCost",
        col("ProductCost").cast(DecimalType(18, 4))
    )

    .withColumn(
        "ProductPrice",
        col("ProductPrice").cast(DecimalType(18, 4))
    )

    # Replace null ProductColor with N/A
    .withColumn(
        "ProductColor",
        when(
            col("ProductColor").isNull(),
            lit("N/A")
        ).otherwise(col("ProductColor"))
    )

    # Normalize ProductSize placeholder 0 to null
    .withColumn(
        "ProductSize",
        when(
            trim(col("ProductSize")) == "0",
            lit(None).cast("string")
        ).otherwise(col("ProductSize"))
    )

    # Normalize ProductStyle placeholder 0 to null
    .withColumn(
        "ProductStyle",
        when(
            trim(col("ProductStyle")) == "0",
            lit(None).cast("string")
        ).otherwise(col("ProductStyle"))
    )

    # Flag products where Price < Cost
    .withColumn(
        "PriceCostAnomaly",
        col("ProductPrice") < col("ProductCost")
    )
)

print("Total Silver Products:", products_silver.count())

display(products_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate schema and data

# COMMAND ----------

products_silver.printSchema()

print("Total rows:", products_silver.count())

print(
    "Null Product Keys:",
    products_silver.filter(col("ProductKey").isNull()).count()
)

print(
    "Null Product Colors:",
    products_silver.filter(col("ProductColor").isNull()).count()
)

print(
    "Null Product Costs:",
    products_silver.filter(col("ProductCost").isNull()).count()
)

print(
    "Null Product Prices:",
    products_silver.filter(col("ProductPrice").isNull()).count()
)

print(
    "Price-Cost Anomalies:",
    products_silver.filter(
        col("PriceCostAnomaly") == True
    ).count()
)

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum

null_counts = products_silver.select([
    spark_sum(
        col(c).isNull().cast("int")
    ).alias(c)
    for c in products_silver.columns
])

display(null_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_products")
)

print("Silver Products successfully saved!")
