# Databricks notebook source
# MAGIC %md
# MAGIC Read Bronze Product Subcategories

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Product Subcategories
subcategories_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/product_subcategories")
)

print("Total Bronze Subcategories:", subcategories_bronze.count())

# Inspect actual data types
subcategories_bronze.printSchema()

# Preview records
display(subcategories_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Subcategories

# COMMAND ----------

from pyspark.sql.functions import col

# Apply Silver transformations
subcategories_silver = (
    subcategories_bronze

    # Convert primary key: String -> Integer
    .withColumn(
        "ProductSubcategoryKey",
        col("ProductSubcategoryKey").cast("int")
    )

    # Convert foreign key: String -> Integer
    .withColumn(
        "ProductCategoryKey",
        col("ProductCategoryKey").cast("int")
    )

    # Remove duplicate subcategory keys
    .dropDuplicates(["ProductSubcategoryKey"])
)

print("Total Silver Subcategories:", subcategories_silver.count())

display(subcategories_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate

# COMMAND ----------

subcategories_silver.printSchema()

print("Total rows:", subcategories_silver.count())

print(
    "Null Subcategory Keys:",
    subcategories_silver.filter(
        col("ProductSubcategoryKey").isNull()
    ).count()
)

print(
    "Null Category Keys:",
    subcategories_silver.filter(
        col("ProductCategoryKey").isNull()
    ).count()
)

print(
    "Duplicate Subcategory Keys:",
    subcategories_silver.groupBy("ProductSubcategoryKey")
    .count()
    .filter(col("count") > 1)
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    subcategories_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_product_subcategories")
)

print("Silver Product Subcategories successfully saved!")
