# AdventureWorks — End-to-End Data Engineering & Analytics

An end-to-end data engineering and business intelligence project built using Microsoft Azure, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, Delta Lake, Unity Catalog, and Power BI.

The project implements a Medallion Architecture to ingest, transform, validate, and model AdventureWorks data before making it available for business analysis through an interactive Power BI report.

## Technology Stack

| Component | Technology |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Storage | Azure Data Lake Storage Gen2 |
| Data Engineering | Azure Databricks |
| Processing | PySpark |
| Data Format | Delta Lake |
| Data Governance | Unity Catalog |
| Data Modelling | Star Schema |
| Business Intelligence | Microsoft Power BI |
| Query Languages | Python, SQL |
| Version Control | Git, GitHub |

## Architecture

The project follows the Medallion Architecture, with data progressing through three layers.

```text
       AdventureWorks CSV Datasets
                   |
                   v
       Azure Data Lake Storage Gen2
                   |
                   v
             BRONZE LAYER
          Raw Delta ingestion
                   |
                   v
             SILVER LAYER
       Data cleaning and transformation
          Standardisation and validation
                   |
                   v
              GOLD LAYER
        Dimensional data modelling
          4 Dimension Tables
            2 Fact Tables
                   |
                   v
                POWER BI
        Data Model, DAX and Reports
```

## Repository Structure

```text
Adventure-works_DE_project/
│
├── data/
│   └── AdventureWorks source CSV files
│
├── notebooks/
│   ├── 01_adventureworks_bronze.ipynb
│   ├── adventure_works-brett/
│   │   ├── 01_adventureworks_bronze.py
│   │   ├── 02_silver_sales.py
│   │   ├── 03_silver_returns.py
│   │   ├── 04_silver_customers.py
│   │   ├── 05_silver_products.py
│   │   ├── 06_silver_product_categories.py
│   │   ├── 07_silver_product_subcategories.py
│   │   ├── 08_silver_territories.py
│   │   ├── 09_silver_calendar.py
│   │   ├── 10_validate_silver.ipynb
│   │   ├── 10_validate_silver.py
│   │   ├── 11_gold_build.py
│   │   └── path config.py
│   └── manifest.mf
│
├── power_bi/
│   └── adventure_works_report.pbix
│
├── reports/
│   ├── Sales_overview.png
│   └── Return_analysys.png
│
├── screenshots/
│   └── Implementation screenshots
│
├── .gitignore
└── README.md
```

## 1. Azure Infrastructure and Storage Configuration

The project began with provisioning the Azure resources required for the data engineering environment.

The setup included:

- Creating the required Azure resources and storage account.
- Configuring Azure Data Lake Storage Gen2 and its input container.
- Creating an Azure Access Connector for Databricks.
- Assigning the required storage permissions to the Access Connector.
- Creating the Azure Databricks workspace.
- Configuring the Unity Catalog storage credential and external location.
- Testing connectivity and ADLS write permissions.

<p align="center"><img src="screenshots/1_create_required_resources.png" width="900" alt="Azure resource setup"></p>

<p align="center"><img src="screenshots/2_create_an_access_connector.png" width="900" alt="Azure Access Connector creation"></p>

<p align="center"><img src="screenshots/3_give_blob-storage_acces-to_access-connector.png" width="900" alt="Storage access permissions"></p>

<p align="center"><img src="screenshots/4-open)databricks-and-create-workspace-and_notebook.png" width="900" alt="Databricks workspace setup"></p>

<p align="center"><img src="screenshots/5-create-credential-and-external-location-in-catalogs.png" width="900" alt="Unity Catalog credential and external location"></p>

<p align="center"><img src="screenshots/6-test-connection.png" width="900" alt="Storage connection validation"></p>

<p align="center"><img src="screenshots/7-Test%20ADLS%20write%20permissions.png" width="900" alt="ADLS write permission test"></p>

## 2. Bronze Layer — Data Ingestion

The Bronze layer ingests the ten original AdventureWorks CSV datasets into Delta format in ADLS Gen2.

The source datasets cover:

- Calendar
- Customers
- Product Categories
- Product Subcategories
- Products
- Returns
- Sales 2015, 2016 and 2017
- Territories

Ingestion metadata was added to support source traceability:

- `_ingestion_date`
- `_source_file`
- `_batch_id`

The source data was retained in its original structure, with minimal ingestion-level processing.

<p align="center"><img src="screenshots/8-bronze-ingestion.png" width="900" alt="Bronze data ingestion"></p>

<p align="center"><img src="screenshots/9-bronze-validation.png" width="900" alt="Bronze data validation"></p>

<p align="center"><img src="screenshots/10-Configure%20Bronze%20and%20Silver%20paths.png" width="900" alt="Bronze and Silver storage path configuration"></p>

## 3. Silver Layer — Data Cleaning and Transformation

The Silver layer applies data cleaning, type corrections, standardisation, and transformation to the Bronze datasets.

The three annual sales datasets were combined into a single consolidated `silver_sales` table.

Transformations included:

- Converting date fields into appropriate date types.
- Correcting numeric and decimal data types.
- Handling missing and placeholder values.
- Standardising customer, product, and territory attributes.
- Creating a sales order-line identifier.
- Removing duplicate records where applicable.
- Deriving calendar attributes.
- Validating keys, null values, and row counts.

The resulting Silver layer contains eight Delta tables:

| Silver Table | Description |
|---|---|
| `silver_sales` | Consolidated sales transactions |
| `silver_returns` | Cleaned return records |
| `silver_customers` | Standardised customer data |
| `silver_products` | Cleaned product attributes and price validation |
| `silver_product_categories` | Product category reference data |
| `silver_product_subcategories` | Product subcategory reference data |
| `silver_territories` | Standardised territory data |
| `silver_calendar` | Calendar data with derived date attributes |

### Silver transformation evidence

<p align="center"><img src="screenshots/11-silver-sales-notebook.png" width="900" alt="Silver sales transformation"></p>

<p align="center"><img src="screenshots/12-silver-rerturns-notebook-and-code.png" width="900" alt="Silver returns transformation"></p>

<p align="center"><img src="screenshots/13-creating-silver-customers-nb.png" width="900" alt="Silver customers transformation"></p>

<p align="center"><img src="screenshots/14-create-silver-products.png" width="900" alt="Silver products transformation"></p>

<p align="center"><img src="screenshots/15-create_silver_product_categories.png" width="900" alt="Silver product categories transformation"></p>

<p align="center"><img src="screenshots/16-create_silver_product_subcategories.png" width="900" alt="Silver product subcategories transformation"></p>

<p align="center"><img src="screenshots/17-create_silver_territories.png" width="900" alt="Silver territories transformation"></p>

<p align="center"><img src="screenshots/18-create_silver_calendar.png" width="900" alt="Silver calendar transformation"></p>

### Silver validation

The Silver validation notebook checks row counts, null values, and key uniqueness to verify the transformed datasets.

<p align="center"><img src="screenshots/19-nb-to-validate-silver-layer.png" width="900" alt="Silver validation results"></p>

<p align="center"><img src="screenshots/20-container-has-silver-layer-all-tables.png" width="900" alt="Silver tables stored in ADLS Gen2"></p>

## 4. Gold Layer — Dimensional Data Modelling

The Gold layer transforms the cleaned Silver datasets into a dimensional model designed for analytical reporting.

A six-table star schema was created, consisting of four dimension tables and two fact tables.

### Dimension Tables

| Table | Description |
|---|---|
| `gold_dim_date` | Calendar attributes and DateKey |
| `gold_dim_customer` | Customer attributes, FullName, Age and AgeGroup |
| `gold_dim_product` | Product attributes with category and subcategory information |
| `gold_dim_territory` | Sales territory attributes |

### Fact Tables

| Table | Description |
|---|---|
| `gold_fact_sales` | Sales transactions at order-line grain |
| `gold_fact_returns` | Return transactions at return-record grain |

### Business Calculations

The sales fact table includes:

- Unit Price
- Unit Cost
- Extended Revenue
- Extended Cost
- Gross Profit
- Order Year

The returns fact table includes Return Quantity and Return Value.

Product category and subcategory information was joined into the product dimension, avoiding separate category and subcategory dimension tables.

Both fact tables were connected to their relevant dimensions using keys.

<p align="center"><img src="screenshots/21-gold-layer-starting-created-a-notebook-to-load-silver-tables.png" width="900" alt="Gold layer notebook and Silver table loading"></p>

<p align="center"><img src="screenshots/25-gold-layer-created-fact-tables-and-dim-tables.png" width="900" alt="Gold dimension and fact tables"></p>

### Unity Catalog and Gold Storage

The Bronze, Silver, and Gold tables were registered under their respective Unity Catalog schemas.

<p align="center"><img src="screenshots/22_unity_catalog_overview.png" width="900" alt="Unity Catalog overview"></p>

<p align="center"><img src="screenshots/23-bronze_layer.png" width="900" alt="Bronze schema"></p>

<p align="center"><img src="screenshots/24_silver_layer.png" width="900" alt="Silver schema"></p>

<p align="center"><img src="screenshots/26_storage-acc-medallion-architechtur.png" width="900" alt="Medallion architecture in ADLS"></p>

## 5. Power BI — Data Modelling and Reporting

The six Gold tables were imported into Power BI to create the analytical data model.

Relationships were established between the dimension and fact tables to support filtering and analysis.

DAX measures were created for:

- Total Revenue
- Gross Profit
- Units Sold
- Return Rate

The final report contains two pages.

### Sales Overview

The Sales Overview page presents sales performance, profitability, category contribution, and customer revenue contribution.

It includes:

- Units Sold KPI
- Total Revenue KPI
- Gross Profit KPI
- Revenue by Category
- Revenue and Profit by Year
- Top 10 Customers by Revenue

<p align="center"><img src="reports/Sales_overview.png" width="1000" alt="Sales Overview Power BI report"></p>

### Returns Analysis

The Returns Analysis page focuses on product return behaviour and category-level return performance.

It includes:

- Return Rate KPI
- Return Rate by Model
- Return Rate by Category
- Model, Territory, and Category filters

<p align="center"><img src="reports/Return_analysys.png" width="1000" alt="Returns Analysis Power BI report"></p>

### Power BI Data Model

<p align="center"><img src="screenshots/27_Data_model_view_with_measures_created_and_relationships.png" width="900" alt="Power BI data model and relationships"></p>

## 6. Databricks Notebook Reference

The following notebooks implement the ingestion, transformation, validation, and dimensional modelling stages of the project.

| Notebook | Purpose |
|---|---|
| `01_adventureworks_bronze.ipynb` | Bronze ingestion notebook for loading the source AdventureWorks datasets. |
| `01_adventureworks_bronze.py` | Python source version of the Bronze ingestion notebook. |
| `02_silver_sales.py` | Combines the 2015, 2016 and 2017 sales datasets and applies sales transformations. |
| `03_silver_returns.py` | Cleans and transforms the returns dataset. |
| `04_silver_customers.py` | Standardises customer attributes and handles missing or placeholder values. |
| `05_silver_products.py` | Transforms product attributes, handles missing values, and validates product cost and price. |
| `06_silver_product_categories.py` | Applies type corrections and key validation to product categories. |
| `07_silver_product_subcategories.py` | Applies type corrections and key validation to product subcategories. |
| `08_silver_territories.py` | Cleans and standardises territory attributes. |
| `09_silver_calendar.py` | Converts calendar dates and creates derived calendar attributes. |
| `10_validate_silver.ipynb` | Validates the Silver layer datasets. |
| `10_validate_silver.py` | Python source version of the Silver validation notebook. |
| `11_gold_build.py` | Builds the Gold dimension and fact tables, calculates analytical measures, and performs Gold-layer validation and business queries. |

The `path config.py` file contains the project path configuration used by the notebooks.

## 7. Gold Layer Business Queries

The Gold layer was used to answer the following business questions:

1. Revenue and Gross Profit by Year.
2. Revenue by Product Category.
3. Return Rate by Product Category.
4. Top 10 Customers by Revenue.

These queries validate the analytical model and provide the basis for the Power BI reporting layer.

---

**Project:** AdventureWorks — End-to-End Data Engineering & Analytics  
**Platform:** Microsoft Azure  
**Data Engineering:** Azure Databricks and PySpark  
**Storage:** Azure Data Lake Storage Gen2 and Delta Lake  
**Governance:** Unity Catalog  
**Reporting:** Microsoft Power BI