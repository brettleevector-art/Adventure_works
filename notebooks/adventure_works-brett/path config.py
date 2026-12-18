# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql.functions import (
    col, lit, trim, upper, lower, initcap,
    regexp_replace, to_date, concat_ws,
    current_timestamp, when,
    year, quarter, month, date_format,
    dayofweek, weekofyear
)

from pyspark.sql.types import DecimalType

# ADLS locations
BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Helper: read Bronze Delta
def read_bronze(table_name):
    path = f"{BRONZE_PATH}/{table_name}"
    return spark.read.format("delta").load(path)

# Helper: write Silver Delta
def write_silver(df, table_name):
    path = f"{SILVER_PATH}/{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

    print(f"SUCCESS: {table_name} saved to {path}")

print("Silver configuration ready")

# COMMAND ----------


