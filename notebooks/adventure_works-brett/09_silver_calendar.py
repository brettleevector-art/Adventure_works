# Databricks notebook source
# MAGIC %md
# MAGIC Read Bronze Calendar

# COMMAND ----------

# ADLS paths
BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"

# Read Bronze Calendar
calendar_bronze = (
    spark.read
    .format("delta")
    .load(f"{BRONZE_PATH}/calendar")
)

print("Total Bronze Calendar Records:", calendar_bronze.count())

# Inspect actual data types
calendar_bronze.printSchema()

# Preview records
display(calendar_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Calendar transformation

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    to_date,
    year,
    quarter,
    month,
    date_format,
    dayofweek,
    weekofyear,
    when
)

# Apply Silver transformations
calendar_silver = (
    calendar_bronze

    # Convert Date: String -> DateType
    .withColumn(
        "Date",
        to_date(col("Date"), "M/d/yyyy")
    )

    # Derive calendar attributes
    .withColumn(
        "Year",
        year(col("Date"))
    )

    .withColumn(
        "Quarter",
        quarter(col("Date"))
    )

    .withColumn(
        "Month",
        month(col("Date"))
    )

    .withColumn(
        "MonthName",
        date_format(col("Date"), "MMMM")
    )

    .withColumn(
        "DayOfWeek",
        date_format(col("Date"), "EEEE")
    )

    .withColumn(
        "WeekOfYear",
        weekofyear(col("Date"))
    )

    .withColumn(
        "IsWeekend",
        when(
            dayofweek(col("Date")).isin(1, 7),
            True
        ).otherwise(False)
    )
)

print("Total Silver Calendar Records:", calendar_silver.count())

display(calendar_silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate schema and records

# COMMAND ----------

calendar_silver.printSchema()

print("Total rows:", calendar_silver.count())

print(
    "Null Dates:",
    calendar_silver.filter(col("Date").isNull()).count()
)

print(
    "Null Years:",
    calendar_silver.filter(col("Year").isNull()).count()
)

print(
    "Null Months:",
    calendar_silver.filter(col("Month").isNull()).count()
)

print(
    "Weekend Records:",
    calendar_silver.filter(col("IsWeekend") == True).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Silver

# COMMAND ----------

(
    calendar_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{SILVER_PATH}/silver_calendar")
)

print("Silver Calendar successfully saved!")
