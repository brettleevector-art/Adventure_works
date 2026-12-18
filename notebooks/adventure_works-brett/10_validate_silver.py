# Databricks notebook source
# MAGIC %md
# MAGIC Configure ADLS path

# COMMAND ----------

BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

SILVER_PATH = f"{BASE_PATH}/silver"

print("Silver validation started")

# COMMAND ----------

display(dbutils.fs.ls(SILVER_PATH))

# COMMAND ----------

expected_counts = {
    "silver_sales": 56046,
    "silver_returns": 1809,
    "silver_customers": 18148,
    "silver_products": 293,
    "silver_product_categories": 4,
    "silver_product_subcategories": 37,
    "silver_territories": 10,
    "silver_calendar": 912
}

validation_results = []

for table, expected in expected_counts.items():

    path = f"{SILVER_PATH}/{table}"

    df = spark.read.format("delta").load(path)

    actual = df.count()

    status = "PASS" if actual == expected else "FAIL"

    validation_results.append(
        (table, expected, actual, status)
    )

validation_df = spark.createDataFrame(
    validation_results,
    ["Table", "Expected_Rows", "Actual_Rows", "Status"]
)

display(validation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC null-rate validation

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    count
)

silver_tables = [
    "silver_sales",
    "silver_returns",
    "silver_customers",
    "silver_products",
    "silver_product_categories",
    "silver_product_subcategories",
    "silver_territories",
    "silver_calendar"
]

null_results = []

for table in silver_tables:

    df = spark.read.format("delta").load(
        f"{SILVER_PATH}/{table}"
    )

    # Calculate total rows and null counts in one aggregation
    expressions = [
        count("*").alias("_total_rows")
    ]

    for column in df.columns:
        expressions.append(
            spark_sum(
                when(col(column).isNull(), 1).otherwise(0)
            ).alias(column)
        )

    stats = df.agg(*expressions).first()

    total_rows = stats["_total_rows"]

    for column in df.columns:

        null_count = stats[column] or 0

        null_rate = (
            (null_count / total_rows) * 100
            if total_rows > 0 else 0
        )

        null_results.append((
            table,
            column,
            int(null_count),
            round(null_rate, 2)
        ))

# Create results DataFrame
null_validation_df = spark.createDataFrame(
    null_results,
    [
        "Table",
        "Column",
        "Null_Count",
        "Null_Rate_Percent"
    ]
)

display(
    null_validation_df.orderBy(
        col("Null_Rate_Percent").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Key uniqueness validation

# COMMAND ----------

from pyspark.sql.functions import col

# Primary/business keys for each Silver table
key_checks = {
    "silver_sales": "SalesOrderLineKey",
    "silver_returns": "ReturnLineKey",
    "silver_customers": "CustomerKey",
    "silver_products": "ProductKey",
    "silver_product_categories": "ProductCategoryKey",
    "silver_product_subcategories": "ProductSubcategoryKey",
    "silver_territories": "SalesTerritoryKey",
    "silver_calendar": "Date"
}

key_results = []

for table, key in key_checks.items():

    df = spark.read.format("delta").load(
        f"{SILVER_PATH}/{table}"
    )

    total_rows = df.count()

    null_keys = df.filter(
        col(key).isNull()
    ).count()

    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    status = (
        "PASS"
        if null_keys == 0 and duplicate_keys == 0
        else "FAIL"
    )

    key_results.append((
        table,
        key,
        total_rows,
        null_keys,
        duplicate_keys,
        status
    ))

key_validation_df = spark.createDataFrame(
    key_results,
    [
        "Table",
        "Key_Column",
        "Total_Rows",
        "Null_Keys",
        "Duplicate_Keys",
        "Status"
    ]
)

display(key_validation_df)
