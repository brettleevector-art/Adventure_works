# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

categories_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/product_categories")
)

print("Total Bronze Categories:", categories_bronze.count())

categories_bronze.printSchema()

display(categories_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Categories

# COMMAND ----------

from pyspark.sql.functions import col

# Apply Silver transformations
categories_silver = (
    categories_bronze

    # Convert ProductCategoryKey: String -> Integer
    .withColumn(
        "ProductCategoryKey",
        col("ProductCategoryKey").cast("int")
    )

    # Remove duplicate category keys
    .dropDuplicates(["ProductCategoryKey"])
)

print("Total Silver Categories:", categories_silver.count())

display(categories_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate

# COMMAND ----------

categories_silver.printSchema()

print("Total rows:", categories_silver.count())

print(
    "Null Category Keys:",
    categories_silver.filter(
        col("ProductCategoryKey").isNull()
    ).count()
)

print(
    "Duplicate Category Keys:",
    categories_silver.groupBy("ProductCategoryKey")
    .count()
    .filter(col("count") > 1)
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    categories_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_product_categories")
)

print("Silver Product Categories successfully saved!")
