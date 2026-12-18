# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Read Bronze Customers

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Customers
customers_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/customers")
)

print("Total Bronze Customers:", customers_bronze.count())

# Inspect actual data types
customers_bronze.printSchema()

# Preview records
display(customers_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Customers transformation

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    trim,
    initcap,
    regexp_replace,
    to_date,
    when,
    lit
)

from pyspark.sql.types import DecimalType

# Apply Silver transformations
customers_silver = (
    customers_bronze

    # Customer key: String -> Integer
    .withColumn(
        "CustomerKey",
        col("CustomerKey").cast("int")
    )

    # BirthDate: String -> Date
    .withColumn(
        "BirthDate",
        to_date(trim(col("BirthDate")), "M/d/yyyy")
    )
    .withColumn(
    "TotalChildren",
    col("TotalChildren").cast("int")
)
    # AnnualIncome: Remove currency symbols and commas
    # Then convert to Decimal
    .withColumn(
        "AnnualIncome",
        regexp_replace(
            trim(col("AnnualIncome")),
            r"[$,]",
            ""
        ).cast(DecimalType(12, 2))
    )

    # Standardise FirstName
    .withColumn(
        "FirstName",
        initcap(trim(col("FirstName")))
    )

    # Standardise LastName
    .withColumn(
        "LastName",
        initcap(trim(col("LastName")))
    )

    # Handle missing Prefix values
    .withColumn(
        "Prefix",
        when(
            col("Prefix").isNull(),
            lit("N/A")
        ).otherwise(col("Prefix"))
    )

    # Handle missing Gender values
    .withColumn(
        "Gender",
        when(
            col("Gender").isNull(),
            lit("U")
        ).otherwise(col("Gender"))
    )

    # Standardise Occupation
    .withColumn(
        "Occupation",
        initcap(trim(col("Occupation")))
    )

    # Standardise EducationLevel
    .withColumn(
        "EducationLevel",
        initcap(trim(col("EducationLevel")))
    )

    # Remove duplicate customers
    .dropDuplicates(["CustomerKey"])
)

print("Total Silver Customers:", customers_silver.count())

display(customers_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate schema and records

# COMMAND ----------

customers_silver.printSchema()

print("Total rows:", customers_silver.count())

print(
    "Null Customer Keys:",
    customers_silver.filter(col("CustomerKey").isNull()).count()
)

print(
    "Null Birth Dates:",
    customers_silver.filter(col("BirthDate").isNull()).count()
)

print(
    "Null Annual Income:",
    customers_silver.filter(col("AnnualIncome").isNull()).count()
)

print(
    "Null Prefix:",
    customers_silver.filter(col("Prefix").isNull()).count()
)

print(
    "Null Gender:",
    customers_silver.filter(col("Gender").isNull()).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    customers_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_customers")
)

print("Silver Customers successfully saved!")
