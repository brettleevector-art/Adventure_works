# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Test: no spark.conf or secrets needed
display(dbutils.fs.ls(f"abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/"))

# COMMAND ----------

STORAGE_ACCOUNT = "strgbrettt"
CONTAINER = "inputcontainer1"

BASE_PATH = (
    f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}"
    ".dfs.core.windows.net"
)

# Test write permission
TEST_PATH = f"{BASE_PATH}/_databricks_write_test"

dbutils.fs.mkdirs(TEST_PATH)

dbutils.fs.put(
    f"{TEST_PATH}/check.txt",
    "Databricks ADLS write test successful",
    True
)

display(dbutils.fs.ls(TEST_PATH))

# Clean up test folder
dbutils.fs.rm(TEST_PATH, True)

# COMMAND ----------

from pyspark.sql.functions import (
    current_timestamp,
    col,
    lit
)

from uuid import uuid4

# Storage locations
BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

BRONZE_PATH = f"{BASE_PATH}/bronze"

# Unique batch ID for this ingestion run
BATCH_ID = str(uuid4())

# Source files and encodings
datasets = {
    "calendar": ("AdventureWorks_Calendar.csv", "UTF-8"),
    "customers": ("AdventureWorks_Customers.csv", "windows-1252"),
    "product_categories": ("AdventureWorks_Product_Categories.csv", "UTF-8"),
    "product_subcategories": ("AdventureWorks_Product_Subcategories.csv", "UTF-8"),
    "products": ("AdventureWorks_Products.csv", "UTF-8"),
    "returns": ("AdventureWorks_Returns.csv", "UTF-8"),
    "sales_2015": ("AdventureWorks_Sales_2015.csv", "UTF-8"),
    "sales_2016": ("AdventureWorks_Sales_2016.csv", "UTF-8"),
    "sales_2017": ("AdventureWorks_Sales_2017.csv", "UTF-8"),
    "territories": ("AdventureWorks_Territories.csv", "UTF-8")
}

# Bronze ingestion
for table_name, (file_name, encoding) in datasets.items():

    source_path = f"{BASE_PATH}/{file_name}"
    target_path = f"{BRONZE_PATH}/{table_name}"

    print(f"Processing: {file_name}")

    # Read CSV
    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", encoding)
        .option("multiLine", "true")
        .load(source_path)
    )

    # Standardize column names
    for old_col in df.columns:
        new_col = old_col.replace("\ufeff", "").strip()

        if old_col != new_col:
            df = df.withColumnRenamed(old_col, new_col)

    # Capture source file path using Unity Catalog-compatible metadata
    df = df.select(
        "*",
        col("_metadata.file_path").alias("_source_file")
    )

    # Add ingestion metadata
    bronze_df = (
        df
        .withColumn("_ingestion_date", current_timestamp())
        .withColumn("_batch_id", lit(BATCH_ID))
    )

    # Write Delta
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    print(f"SUCCESS: {table_name}")

print("BRONZE INGESTION COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC VALIDATING BRONZE LAYER

# COMMAND ----------

bronze_tables = [
    "calendar", "customers",
    "product_categories", "product_subcategories",
    "products", "returns",
    "sales_2015", "sales_2016",
    "sales_2017", "territories"
]

for table in bronze_tables:

    path = f"{BRONZE_PATH}/{table}"

    df = spark.read.format("delta").load(path)

    print(f"{table}: {df.count()} rows")

    display(df.limit(3))
