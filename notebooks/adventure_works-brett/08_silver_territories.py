# Databricks notebook source
# MAGIC %md
# MAGIC Read Bronze Territories

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Territories
territories_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/territories")
)

print("Total Bronze Territories:", territories_bronze.count())

# Inspect actual data types
territories_bronze.printSchema()

# Preview records
display(territories_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Territories

# COMMAND ----------

from pyspark.sql.functions import col, trim

territories_silver = (
    territories_bronze

    # Convert key: String -> Integer
    .withColumn(
        "SalesTerritoryKey",
        col("SalesTerritoryKey").cast("int")
    )

    # Trim text fields
    .withColumn("Region", trim(col("Region")))
    .withColumn("Country", trim(col("Country")))
    .withColumn("Continent", trim(col("Continent")))
)

print("Total Silver Territories:", territories_silver.count())

display(territories_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate

# COMMAND ----------

territories_silver.printSchema()

print("Total rows:", territories_silver.count())

print(
    "Null Territory Keys:",
    territories_silver.filter(
        col("SalesTerritoryKey").isNull()
    ).count()
)

print(
    "Duplicate Territory Keys:",
    territories_silver.groupBy("SalesTerritoryKey")
    .count()
    .filter(col("count") > 1)
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    territories_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_territories")
)

print("Silver Territories successfully saved!")

# COMMAND ----------

# MAGIC %md
# MAGIC
