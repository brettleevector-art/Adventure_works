# Databricks notebook source
# MAGIC %md
# MAGIC Configure paths

# COMMAND ----------

BASE_PATH = "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"

SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"

# Create Gold folder
dbutils.fs.mkdirs(GOLD_PATH)

print("Gold storage location:", GOLD_PATH)
print("Gold layer initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver Delta tables

# COMMAND ----------

# Read Silver Delta tables

sales = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_sales")
)

returns = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_returns")
)

customers = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_customers")
)

products = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_products")
)

subcategories = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_product_subcategories")
)

categories = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_product_categories")
)

territories = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_territories")
)

calendar = (
    spark.read.format("delta")
    .load(f"{SILVER_PATH}/silver_calendar")
)

print("All 8 Silver tables loaded successfully!")

# COMMAND ----------

# Inspect Silver Calendar schema
calendar.printSchema()

# Preview calendar records
display(calendar.limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

for row in _sqldf.select("catalog").collect():
    print(row["catalog"])

# COMMAND ----------

# MAGIC %md
# MAGIC Create the three schemas

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS brettdatabrickgng.bronze;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS brettdatabrickgng.silver;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS brettdatabrickgng.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN brettdatabrickgng;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN brettdatabrickgng.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW STORAGE CREDENTIALS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.silver.silver_sales
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/silver/silver_sales';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN brettdatabrickgng.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.silver.silver_sales;

# COMMAND ----------

# MAGIC %md
# MAGIC register silver tables
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# Storage configuration

BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

BRONZE_PATH = f"{BASE_PATH}/bronze"
SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"

CATALOG = "brettdatabrickgng"

print("Storage configuration loaded")
print("Silver path:", SILVER_PATH)
print("Catalog:", CATALOG)


# Register existing Silver Delta folders in Unity Catalog

silver_tables = {
    "silver_returns": f"{SILVER_PATH}/silver_returns",
    "silver_customers": f"{SILVER_PATH}/silver_customers",
    "silver_products": f"{SILVER_PATH}/silver_products",
    "silver_product_categories": f"{SILVER_PATH}/silver_product_categories",
    "silver_product_subcategories": f"{SILVER_PATH}/silver_product_subcategories",
    "silver_territories": f"{SILVER_PATH}/silver_territories",
    "silver_calendar": f"{SILVER_PATH}/silver_calendar"
}

for table_name, location in silver_tables.items():

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        brettdatabrickgng.silver.{table_name}
        USING DELTA
        LOCATION '{location}'
    """)

    print(f"Registered: {table_name}")

print("All remaining Silver tables registered!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN brettdatabrickgng.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Register Bronze tables

# COMMAND ----------

# Storage and catalog configuration
BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

CATALOG = "brettdatabrickgng"

BRONZE_PATH = f"{BASE_PATH}/bronze"

# Existing Bronze Delta tables
bronze_tables = [
    "calendar",
    "customers",
    "product_categories",
    "product_subcategories",
    "products",
    "returns",
    "sales_2015",
    "sales_2016",
    "sales_2017",
    "territories"
]

# Register existing Delta folders
for table_name in bronze_tables:

    location = f"{BRONZE_PATH}/{table_name}"

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {CATALOG}.bronze.{table_name}
        USING DELTA
        LOCATION '{location}'
    """)

    print(f"Registered: {table_name}")

print("All 10 Bronze tables registered successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN brettdatabrickgng.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC Read Calendar from Unity Catalog

# COMMAND ----------

# Catalog configuration
CATALOG = "brettdatabrickgng"

BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"

# Read registered Silver Calendar table
calendar = spark.table(
    f"{CATALOG}.silver.silver_calendar"
)

print("Silver Calendar loaded:", calendar.count())

calendar.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Build gold_dim_date

# COMMAND ----------

from pyspark.sql.functions import col, date_format

# Build Gold Date Dimension
dim_date = (
    calendar

    # Create numeric DateKey: yyyyMMdd
    .withColumn(
        "DateKey",
        date_format(col("Date"), "yyyyMMdd").cast("int")
    )

    # Create YearMonth
    .withColumn(
        "YearMonth",
        date_format(col("Date"), "yyyy-MM")
    )

    # Rename DayOfWeek to DayName
    .withColumnRenamed(
        "DayOfWeek",
        "DayName"
    )

    # Select Gold dimension columns
    .select(
        "DateKey",
        "Date",
        "Year",
        "Quarter",
        "Month",
        "MonthName",
        "YearMonth",
        "DayName",
        "WeekOfYear",
        "IsWeekend"
    )
)

print("Gold Date Dimension:", dim_date.count())

display(dim_date.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Save to ADLS Gold

# COMMAND ----------

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/gold_dim_date")
)

print("gold_dim_date saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_dim_date
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_dim_date';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_dim_date;

# COMMAND ----------

# MAGIC %md
# MAGIC building dim customers
# MAGIC

# COMMAND ----------

# Read registered Silver Customers table
customers = spark.table(
    "brettdatabrickgng.silver.silver_customers"
)

print("Silver Customers:", customers.count())

# Inspect actual schema
customers.printSchema()

# Preview records
display(customers.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Import functions and transform

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    concat_ws,
    floor,
    months_between,
    current_date,
    when
)

# Build Gold Customer Dimension
dim_customer = (
    customers

    # Combine FirstName and LastName
    .withColumn(
        "FullName",
        concat_ws(" ", col("FirstName"), col("LastName"))
    )

    # Calculate Age from BirthDate
    .withColumn(
        "Age",
        floor(
            months_between(
                current_date(),
                col("BirthDate")
            ) / 12
        )
    )

    # Create AgeGroup
    .withColumn(
        "AgeGroup",
        when(col("Age") < 30, "Under 30")
        .when(col("Age") < 45, "30-44")
        .when(col("Age") < 60, "45-59")
        .otherwise("60+")
    )

    # Select Gold dimension columns
    .select(
        "CustomerKey",
        "FullName",
        "FirstName",
        "LastName",
        "Gender",
        "BirthDate",
        "Age",
        "AgeGroup",
        "MaritalStatus",
        "AnnualIncome",
        "TotalChildren",
        "EducationLevel",
        "Occupation",
        "HomeOwner"
    )
)

print("Gold Customer Dimension:", dim_customer.count())

display(dim_customer.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect schema and validate

# COMMAND ----------

dim_customer.printSchema()

print("Total Customers:", dim_customer.count())

print(
    "Distinct Customer Keys:",
    dim_customer.select("CustomerKey").distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Gold

# COMMAND ----------

(
    dim_customer.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/gold_dim_customer")
)

print("gold_dim_customer saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_dim_customer
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_dim_customer';

# COMMAND ----------

# MAGIC %md
# MAGIC Verify registration

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_dim_customer;

# COMMAND ----------

# MAGIC %md
# MAGIC Load the three Silver tables

# COMMAND ----------

# Read registered Silver tables through Unity Catalog

products = spark.table(
    "brettdatabrickgng.silver.silver_products"
)

subcategories = spark.table(
    "brettdatabrickgng.silver.silver_product_subcategories"
)

categories = spark.table(
    "brettdatabrickgng.silver.silver_product_categories"
)

print("Products:", products.count())
print("Subcategories:", subcategories.count())
print("Categories:", categories.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Build Product Dimension

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    round as spark_round
)

# Build Gold Product Dimension
dim_product = (
    products

    # Join Product Subcategories
    .join(
        subcategories,
        "ProductSubcategoryKey",
        "left"
    )

    # Join Product Categories
    .join(
        categories,
        "ProductCategoryKey",
        "left"
    )

    # Calculate profit margin percentage
    .withColumn(
        "MarginPct",
        spark_round(
            (col("ProductPrice") - col("ProductCost"))
            / col("ProductPrice"),
            4
        )
    )

    # Select required Gold columns
    .select(
        "ProductKey",
        "ProductSKU",
        "ProductName",
        "ModelName",
        "ProductColor",
        "ProductSize",
        "ProductStyle",
        "SubcategoryName",
        "CategoryName",
        "ProductCost",
        "ProductPrice",
        "MarginPct"
    )
)

print("Gold Product Dimension:", dim_product.count())

display(dim_product.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect and validate

# COMMAND ----------

dim_product.printSchema()

print("Total Products:", dim_product.count())

print(
    "Distinct Product Keys:",
    dim_product.select("ProductKey").distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Gold

# COMMAND ----------

(
    dim_product.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/gold_dim_product")
)

print("gold_dim_product saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_dim_product
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_dim_product';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_dim_product;

# COMMAND ----------

# MAGIC %md
# MAGIC Build gold_dim_territory

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver Territories

# COMMAND ----------

# Read registered Silver Territories
territories = spark.table(
    "brettdatabrickgng.silver.silver_territories"
)

print("Silver Territories:", territories.count())

territories.printSchema()

display(territories)

# COMMAND ----------

# MAGIC %md
# MAGIC Build Territory Dimension

# COMMAND ----------

# Build Gold Territory Dimension
dim_territory = (
    territories

    # Rename SalesTerritoryKey to TerritoryKey
    .withColumnRenamed(
        "SalesTerritoryKey",
        "TerritoryKey"
    )

    # Select required Gold columns
    .select(
        "TerritoryKey",
        "Region",
        "Country",
        "Continent"
    )
)

print("Gold Territory Dimension:", dim_territory.count())

display(dim_territory)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect and validate

# COMMAND ----------

dim_territory.printSchema()

print("Total Territories:", dim_territory.count())

print(
    "Distinct Territory Keys:",
    dim_territory.select("TerritoryKey").distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Write to ADLS Gold

# COMMAND ----------

(
    dim_territory.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/gold_dim_territory")
)

print("gold_dim_territory saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_dim_territory
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_dim_territory';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_dim_territory;

# COMMAND ----------

# MAGIC %md
# MAGIC Build gold_fact_sales

# COMMAND ----------

# MAGIC %md
# MAGIC Load required Silver tables

# COMMAND ----------

# Project configuration
CATALOG = "brettdatabrickgng"

BASE_PATH = (
    "abfss://inputcontainer1@strgbrettt.dfs.core.windows.net"
)

SILVER_PATH = f"{BASE_PATH}/silver"
GOLD_PATH = f"{BASE_PATH}/gold"

# Load registered Silver tables
sales = spark.table(
    f"{CATALOG}.silver.silver_sales"
)

products = spark.table(
    f"{CATALOG}.silver.silver_products"
)

returns = spark.table(
    f"{CATALOG}.silver.silver_returns"
)

print("Sales:", sales.count())
print("Products:", products.count())
print("Returns:", returns.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Create the price lookup

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    date_format,
    year
)

# Product price and cost lookup
price_lookup = products.select(
    "ProductKey",
    "ProductPrice",
    "ProductCost"
)

display(price_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Fact Sales

# COMMAND ----------

# Build Gold Fact Sales
fact_sales = (
    sales

    # Join Sales with Product pricing
    .join(
        price_lookup,
        "ProductKey",
        "left"
    )

    # Convert dates into numeric DateKeys
    .withColumn(
        "OrderDateKey",
        date_format(
            col("OrderDate"),
            "yyyyMMdd"
        ).cast("int")
    )

    .withColumn(
        "StockDateKey",
        date_format(
            col("StockDate"),
            "yyyyMMdd"
        ).cast("int")
    )

    # Unit price and cost
    .withColumn(
        "UnitPrice",
        col("ProductPrice")
    )

    .withColumn(
        "UnitCost",
        col("ProductCost")
    )

    # Calculate revenue
    .withColumn(
        "ExtendedRevenue",
        col("OrderQuantity") * col("ProductPrice")
    )

    # Calculate cost
    .withColumn(
        "ExtendedCost",
        col("OrderQuantity") * col("ProductCost")
    )

    # Calculate gross profit
    .withColumn(
        "GrossProfit",
        col("ExtendedRevenue") - col("ExtendedCost")
    )

    # Extract year for partitioning
    .withColumn(
        "OrderYear",
        year(col("OrderDate"))
    )

    # Select Gold fact columns
    .select(
        # Keys
        "SalesOrderLineKey",
        "OrderNumber",
        "OrderLineItem",
        "OrderDateKey",
        "StockDateKey",
        "CustomerKey",
        "ProductKey",
        "TerritoryKey",

        # Measures
        "OrderQuantity",
        "UnitPrice",
        "UnitCost",
        "ExtendedRevenue",
        "ExtendedCost",
        "GrossProfit",

        # Partition column
        "OrderYear"
    )
)

print("Gold Fact Sales:", fact_sales.count())

display(fact_sales.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Save Fact Sales to ADLS Gold

# COMMAND ----------

(
    fact_sales.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("OrderYear")
    .save(f"{GOLD_PATH}/gold_fact_sales")
)

print("gold_fact_sales saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_fact_sales
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_fact_sales';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_fact_sales;

# COMMAND ----------

# MAGIC %md
# MAGIC Build gold_fact_returns

# COMMAND ----------

# MAGIC %md
# MAGIC Transform Fact Returns

# COMMAND ----------

# Build Gold Fact Returns
fact_returns = (
    returns

    # Join Returns with Product pricing
    .join(
        price_lookup,
        "ProductKey",
        "left"
    )

    # Generate ReturnDateKey
    .withColumn(
        "ReturnDateKey",
        date_format(
            col("ReturnDate"),
            "yyyyMMdd"
        ).cast("int")
    )

    # Calculate Return Value
    .withColumn(
        "ReturnValue",
        col("ReturnQuantity") * col("ProductPrice")
    )

    # Select Gold fact columns
    .select(
        "ReturnDateKey",
        "ProductKey",
        "TerritoryKey",
        "ReturnQuantity",
        "ReturnValue"
    )
)

print("Gold Fact Returns:", fact_returns.count())

display(fact_returns.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Save to ADLS Gold

# COMMAND ----------

(
    fact_returns.write
    .format("delta")
    .mode("overwrite")
    .save(f"{GOLD_PATH}/gold_fact_returns")
)

print("gold_fact_returns saved successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC Register in Unity Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC brettdatabrickgng.gold.gold_fact_returns
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC LOCATION
# MAGIC 'abfss://inputcontainer1@strgbrettt.dfs.core.windows.net/gold/gold_fact_returns';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM brettdatabrickgng.gold.gold_fact_returns;

# COMMAND ----------

# MAGIC %md
# MAGIC Gold validation

# COMMAND ----------

# MAGIC %md
# MAGIC Row count validation

# COMMAND ----------

# Read registered Gold fact tables
gold_sales = spark.table(
    "brettdatabrickgng.gold.gold_fact_sales"
)

gold_returns = spark.table(
    "brettdatabrickgng.gold.gold_fact_returns"
)

# Row count comparison
print("Silver Sales :", sales.count())
print("Gold Sales   :", gold_sales.count())

print("Silver Returns:", returns.count())
print("Gold Returns  :", gold_returns.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Orphan key validation

# COMMAND ----------

dim_product = spark.table(
    "brettdatabrickgng.gold.gold_dim_product"
)

dim_customer = spark.table(
    "brettdatabrickgng.gold.gold_dim_customer"
)

dim_territory = spark.table(
    "brettdatabrickgng.gold.gold_dim_territory"
)

dim_date = spark.table(
    "brettdatabrickgng.gold.gold_dim_date"
)

# COMMAND ----------

fs = gold_sales

checks = {
    "Missing products": fs.join(
        dim_product,
        "ProductKey",
        "left_anti"
    ),

    "Missing customers": fs.join(
        dim_customer,
        "CustomerKey",
        "left_anti"
    ),

    "Missing territories": fs.join(
        dim_territory,
        "TerritoryKey",
        "left_anti"
    ),

    "Missing order dates": fs.join(
        dim_date.select(
            col("DateKey").alias("OrderDateKey")
        ),
        "OrderDateKey",
        "left_anti"
    )
}

for name, df in checks.items():
    print(name, ":", df.count())

# COMMAND ----------

fr = gold_returns

return_checks = {
    "Missing return products": fr.join(
        dim_product.select("ProductKey"),
        "ProductKey",
        "left_anti"
    ),

    "Missing return territories": fr.join(
        dim_territory.select("TerritoryKey"),
        "TerritoryKey",
        "left_anti"
    ),

    "Missing return dates": fr.join(
        dim_date.select(
            col("DateKey").alias("ReturnDateKey")
        ),
        "ReturnDateKey",
        "left_anti"
    )
}

for name, df in return_checks.items():
    print(name, ":", df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Check missing revenue

# COMMAND ----------

print(
    "Null revenue rows:",
    fs.filter(
        col("ExtendedRevenue").isNull()
    ).count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check dimension key uniqueness

# COMMAND ----------

print(
    "Product:",
    dim_product.count(),
    dim_product.select("ProductKey").distinct().count()
)

print(
    "Customer:",
    dim_customer.count(),
    dim_customer.select("CustomerKey").distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Business questions

# COMMAND ----------

# MAGIC %md
# MAGIC Revenue and profit by year

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     d.Year,
# MAGIC     SUM(f.ExtendedRevenue) AS Revenue,
# MAGIC     SUM(f.GrossProfit) AS Profit
# MAGIC
# MAGIC FROM brettdatabrickgng.gold.gold_fact_sales f
# MAGIC
# MAGIC JOIN brettdatabrickgng.gold.gold_dim_date d
# MAGIC     ON f.OrderDateKey = d.DateKey
# MAGIC
# MAGIC GROUP BY d.Year
# MAGIC
# MAGIC ORDER BY d.Year;

# COMMAND ----------

# MAGIC %md
# MAGIC Revenue by category

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     p.CategoryName,
# MAGIC     SUM(f.ExtendedRevenue) AS Revenue
# MAGIC
# MAGIC FROM brettdatabrickgng.gold.gold_fact_sales f
# MAGIC
# MAGIC JOIN brettdatabrickgng.gold.gold_dim_product p
# MAGIC     ON f.ProductKey = p.ProductKey
# MAGIC
# MAGIC GROUP BY p.CategoryName
# MAGIC
# MAGIC ORDER BY Revenue DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Return rate by category

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH sold AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         ProductKey,
# MAGIC         SUM(OrderQuantity) AS QtySold
# MAGIC
# MAGIC     FROM brettdatabrickgng.gold.gold_fact_sales
# MAGIC
# MAGIC     GROUP BY ProductKey
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC returned AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         ProductKey,
# MAGIC         SUM(ReturnQuantity) AS QtyReturned
# MAGIC
# MAGIC     FROM brettdatabrickgng.gold.gold_fact_returns
# MAGIC
# MAGIC     GROUP BY ProductKey
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     p.CategoryName,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(COALESCE(r.QtyReturned, 0))
# MAGIC         / SUM(s.QtySold) * 100,
# MAGIC         2
# MAGIC     ) AS ReturnRate
# MAGIC
# MAGIC FROM sold s
# MAGIC
# MAGIC JOIN brettdatabrickgng.gold.gold_dim_product p
# MAGIC     ON s.ProductKey = p.ProductKey
# MAGIC
# MAGIC LEFT JOIN returned r
# MAGIC     ON s.ProductKey = r.ProductKey
# MAGIC
# MAGIC GROUP BY p.CategoryName;

# COMMAND ----------

# MAGIC %md
# MAGIC Top 10 customers

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     c.FullName,
# MAGIC     SUM(f.ExtendedRevenue) AS Revenue
# MAGIC
# MAGIC FROM brettdatabrickgng.gold.gold_fact_sales f
# MAGIC
# MAGIC JOIN brettdatabrickgng.gold.gold_dim_customer c
# MAGIC     ON f.CustomerKey = c.CustomerKey
# MAGIC
# MAGIC GROUP BY c.FullName
# MAGIC
# MAGIC ORDER BY Revenue DESC
# MAGIC
# MAGIC LIMIT 10;