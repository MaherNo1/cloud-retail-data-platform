# Cloud Retail Data Lake & Data Warehouse on Microsoft Azure

![Azure](https://img.shields.io/badge/Microsoft%20Azure-ADLS%20Gen2%20%7C%20Synapse-0078D4?logo=microsoftazure&logoColor=white)
![PySpark](https://img.shields.io/badge/ETL-PySpark-E25A1C?logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/Serving-Synapse%20Serverless%20SQL-CC2927?logo=microsoftsqlserver&logoColor=white)
![License](https://img.shields.io/badge/Data%20License-CC%20BY%204.0-lightgrey)

An end-to-end batch data engineering platform built on **Azure Data Lake Storage Gen2**, **Azure Synapse Analytics**, **PySpark**, and **T-SQL**. Three raw source files in three formats (`CSV`, `JSON`, `Parquet`) land in a Medallion lake, are validated, cleaned, and joined in a Synapse Spark notebook, modeled into a **Kimball Star Schema**, and served to SQL consumers via Synapse Serverless external tables and analytical views.

* **Program:** DEPI Round 5 — Data Engineering Capstone Project
* **Project Documentation:** [Cloud_Retail_Data_Lake_DWH_Documentation.pdf](Cloud_Retail_Data_Lake_DWH_Documentation.pdf)
* **Architecture Infographic:** [View JPEG](docs/diagrams/Project-Infographic.jpeg) | [Download Print PDF](docs/diagrams/Project-Infographic.pdf)

![Project Architecture & Summary](docs/diagrams/Project-Infographic.jpeg)

---

## Executive Summary

| Component | Implementation Details |
| :--- | :--- |
| **Source Dataset** | UCI Online Retail II (`1,044,527` sales lines after worksheet overlap deduplication) |
| **Ingested Formats** | `CSV` (transactions), `JSON` (product catalog), `Parquet` (market reference) |
| **Data Lake Storage** | ADLS Gen2 with Hierarchical Namespace (`raw` $\rightarrow$ `processed` $\rightarrow$ `curated`) |
| **ETL & Modeling** | PySpark on Azure Synapse Spark Pool (batch processing, explicit schemas) |
| **Data Model** | Kimball Star Schema: `fact_sales` + 4 dimensions (`dim_product`, `dim_customer`, `dim_store`, `dim_date`) |
| **SQL Serving Layer** | Synapse Serverless SQL Pool (`RetailLakeDW`): 5 external tables, 7 views, 8 analytical queries |
| **Curated Output** | `1,003,357` validated sales lines \| `11,188,061` units \| `19,643,861.62 GBP` total revenue |

---

## Table of Contents

1. [Architecture](#1-architecture)
2. [Dataset & Reference Data](#2-dataset--reference-data)
3. [Repository Layout](#3-repository-layout)
4. [Data Model (Kimball Star Schema)](#4-data-model-kimball-star-schema)
5. [ETL Pipeline Workflow](#5-etl-pipeline-workflow)
6. [Setup & Execution Guide](#6-setup--execution-guide)
7. [Pipeline Results & Reconciliation](#7-pipeline-results--reconciliation)
8. [Key Design Decisions](#8-key-design-decisions)
9. [Limitations & Future Roadmap](#9-limitations--future-roadmap)
10. [Project Team](#10-project-team)
11. [References](#11-references)

---

## 1. Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Files (Batch)"]
        S1["retail_sales.csv"]
        S2["product_catalog.json"]
        S3["market_reference.parquet"]
    end

    subgraph ADLS["ADLS Gen2 (Medallion Lake)"]
        Z1["raw/\n(Immutable source copies)"]
        Z2["processed/\n(Cleaned & joined Parquet)"]
        Z3["curated/\n(Star Schema Parquet)"]
        Z1 --> Z2 --> Z3
    end

    subgraph Spark["Synapse Spark Pool"]
        NB["retail_medallion_synapse.ipynb\n(Schema checks, cleansing, modeling)"]
    end

    subgraph SQL["Synapse Serverless SQL"]
        EXT["5 External Tables\n+ 7 Views (RetailLakeDW)"]
    end

    Sources --> Z1
    Z1 -.-> NB
    NB -.-> Z2
    NB -.-> Z3
    Z3 --> EXT --> Consumers["Business Analysts & BI"]

```

### Medallion Storage Zones & Taxonomy

Each zone isolates a single responsibility so any data anomaly can be traced back to its exact stage:

| Zone | Contents | Written By |
| --- | --- | --- |
| **`raw`** | The three source files stored byte-for-byte as received in dated folders | Manual upload + Notebook landing step |
| **`processed`** | All three sources validated, cleaned, and joined into a unified Parquet dataset | PySpark notebook (`retail_medallion_synapse.ipynb`) |
| **`curated`** | Dimensional model (`fact_sales` partitioned by invoice date + 4 dimension tables) | PySpark notebook (`retail_medallion_synapse.ipynb`) |

**Folder Taxonomy (Requirement `FR-04`):** `/{zone}/{domain}/{dataset}/{yyyy}/{mm}/{dd}/`

```text
raw/retail/sales_csv/{load_date}/retail_sales.csv
raw/retail/product_catalog/{load_date}/product_catalog.json
raw/retail/market_reference/{load_date}/market_reference.parquet
processed/retail/sales_clean/{run_date}/*.parquet
curated/retail/fact_sales/{invoice_date}/*.parquet
curated/retail/dim_product/*.parquet
curated/retail/dim_customer/*.parquet
curated/retail/dim_store/*.parquet
curated/retail/dim_date/*.parquet

```

---

## 2. Dataset & Reference Data

### 2.1 Transactions Dataset (Real & Cited)

`retail_sales.csv` is derived from the **Online Retail II** dataset on the UCI Machine Learning Repository (Dataset ID: `502`), containing all invoice lines from a UK-based, registered online gift retailer between **1 December 2009** and **9 December 2011** (`1,067,371` raw rows across two yearly worksheets).

* **Columns:** `InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID`, `Country`
* **Dataset Page:** [https://archive.ics.uci.edu/dataset/502/online+retail+ii](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
* **DOI:** [https://doi.org/10.24432/C5CG6D](https://doi.org/10.24432/C5CG6D)
* **License:** Creative Commons Attribution 4.0 International (CC BY 4.0)
* **Citation:** Chen, D. (2012). *Online Retail II* [Dataset]. UCI Machine Learning Repository.

The dataset exhibits real-world data quality challenges: cancellation invoices (prefixed with `C`), negative quantities/returns, zero unit prices, non-product adjustment/postage codes, missing customer IDs, and a 9-day overlap between the two yearly worksheets.

### 2.2 Master Reference Files (Constructed)

Because the UCI dataset contains only transactional invoice columns—without a product master, category taxonomy, or store/region hierarchy—two additional raw reference files are generated by `build_reference_data.py` to represent upstream master systems in `JSON` and `Parquet` formats:

| File | Format | Rows | Attributes Carried | Source / Derivation |
| --- | --- | --- | --- | --- |
| `product_catalog.json` | JSON | `5,304` | `stock_code`, `product_name`, `category`, `is_product` | Derived from transaction descriptions via `build_reference_data.py` |
| `market_reference.parquet` | Parquet | `43` | `country`, `store_id`, `store_name`, `region` | Country-to-market mapping exported by `build_reference_data.py` |

> **Transparency Note:** These two files are synthetic reference datasets built specifically for this capstone to satisfy multi-format ingestion (`CSV`, `JSON`, `Parquet`) and dimensional modeling requirements, rather than exports from an enterprise ERP.

**Derivation Logic & Master Data Contracts:**

* **`description`:** Uses the most recent valid description per `StockCode`, filtering out operational notes (e.g., `"check"`, `"damaged"`).
* **`is_product`:** Boolean flag set to `false` for non-merchandise codes (postage, carriage, manual adjustments, discounts, samples, bank charges, marketplace fees, charity commissions, bad-debt adjustments, test items, and gift vouchers).
* **`category`:** Assigned via deterministic keyword rules over product descriptions, defaulting to `"Uncategorised"` when no rule matches.
* **`store_id`, `store_name`, `region`:** Maps each country to a distinct online market/store entry.
* **Strict Referential Contract:** On every execution, the PySpark pipeline verifies that **100%** of stock codes and countries in the transactions resolve to exactly one master record; any unmatched key halts the pipeline immediately.

---

## 3. Repository Layout

```text
.
├── README.md
├── Cloud_Retail_Data_Lake_DWH_Documentation.pdf   # Official project documentation (v1.0)
├── retail_medallion_synapse.ipynb                 # PySpark ETL & modeling notebook for Synapse Spark
├── synapse_external_tables.sql                    # SQL layer: DB, credentials, external tables, views, queries
├── retail_xlsx_to_csv.py                          # Step 0a: Merges 2 Excel sheets into 1 deduplicated CSV
├── build_reference_data.py                        # Step 0b: Generates JSON product catalog & Parquet markets
├── data/                                          # Local working directory (git-ignored)
│   ├── online_retail_II.xlsx                      # Raw UCI workbook (43.5 MB)
│   ├── retail_sales.csv                           # Output of retail_xlsx_to_csv.py
│   ├── product_catalog.json                       # Output of build_reference_data.py
│   └── market_reference.parquet                   # Output of build_reference_data.py
└── docs/
    └── diagrams/
        ├── Project-Infographic.jpeg               # One-page architecture & results summary
        ├── Project-Infographic.pdf                # Print-quality infographic
        └── README.md

```

*Note: The `data/` directory is excluded from version control and can be reproduced deterministically using the two Python scripts in Step 0.*

---

## 4. Data Model (Kimball Star Schema)

```mermaid
erDiagram
    FACT_SALES }o--|| DIM_DATE : "date_key"
    FACT_SALES }o--|| DIM_PRODUCT : "product_key"
    FACT_SALES }o--|| DIM_CUSTOMER : "customer_key"
    FACT_SALES }o--|| DIM_STORE : "store_key"

    FACT_SALES {
        bigint sale_line_key PK
        varchar invoice_id
        bigint invoice_line
        date invoice_date
        int invoice_hour
        int date_key FK
        bigint product_key FK
        bigint customer_key FK
        bigint store_key FK
        bigint quantity
        double unit_price
        double line_amount
    }

    DIM_PRODUCT {
        bigint product_key PK
        varchar product_id
        varchar product_name
        varchar category
        date first_sold_date
        date last_sold_date
        double avg_unit_price
    }

    DIM_CUSTOMER {
        bigint customer_key PK
        varchar customer_id
        varchar customer_country
    }

    DIM_STORE {
        bigint store_key PK
        varchar store_id
        varchar store_name
        varchar region
        varchar country
    }

    DIM_DATE {
        int date_key PK
        date date
        int year_number
        int quarter_number
        int month_number
        varchar month_name
        int day_of_month
        int day_of_week
        varchar day_name
        bit is_weekend
    }

```

### Fact Table: `fact_sales` (Grain: One Row per Invoice Line)

| Column | Data Type | Description |
| --- | --- | --- |
| `sale_line_key` | `bigint` | Surrogate primary key for each sales line |
| `invoice_id` | `varchar` | Source invoice/receipt identifier (degenerate dimension) |
| `invoice_line` | `bigint` | Line sequence number within the invoice |
| `invoice_date` | `date` | Transaction date used for daily folder partitioning |
| `invoice_hour` | `int` | Hour of day (`0–23`) when the order was placed |
| `date_key` | `int` | Foreign key to `dim_date` formatted as `YYYYMMDD` (e.g., `20101201`) |
| `product_key` | `bigint` | Foreign key to `dim_product` |
| `customer_key` | `bigint` | Foreign key to `dim_customer` (`0` = Unknown Customer) |
| `store_key` | `bigint` | Foreign key to `dim_store` |
| `quantity` | `bigint` | Number of units sold on the line |
| `unit_price` | `double` | Unit price in GBP (£) |
| `line_amount` | `double` | Calculated as `quantity × unit_price`, rounded to 2 decimal places |

### Dimension Tables

| Table | Columns | Source |
| --- | --- | --- |
| **`dim_product`** | `product_key`, `product_id`, `product_name`, `category`, `first_sold_date`, `last_sold_date`, `avg_unit_price` | Enriched from `product_catalog.json` + sales aggregations |
| **`dim_customer`** | `customer_key`, `customer_id`, `customer_country` | Extracted from transactions + synthetic `0` (`UNKNOWN`) member |
| **`dim_store`** | `store_key`, `store_id`, `store_name`, `region`, `country` | Loaded from `market_reference.parquet` |
| **`dim_date`** | `date_key`, `date`, `year_number`, `quarter_number`, `month_number`, `month_name`, `day_of_month`, `day_of_week`, `day_name`, `is_weekend` | Programmatically generated calendar dimension |

---

## 5. ETL Pipeline Workflow

`retail_medallion_synapse.ipynb` executes sequentially on a Synapse Spark pool with explicit schemas (`FR-07`) and immutable raw storage (`FR-03`, `FR-06`):

1. **Raw Landing:** Copies the three source files into dated subdirectories under `raw/retail/` to preserve historical loads.
2. **CSV Schema Validation:** Verifies the 8-column header of `retail_sales.csv` against the declared `StructType` schema and halts if any column is missing.
3. **JSON Catalog Validation:** Reads `product_catalog.json` with an explicit schema and asserts `stock_code` uniqueness before joining.
4. **Parquet Reference Validation:** Reads `market_reference.parquet` and validates its physical schema against the declared schema.
5. **Master Data Coverage Gate:** Confirms every `StockCode` and `Country` in the sales dataset maps to a master record; stops execution on any orphan key.
6. **Data Cleansing & Audit:** Applies quality rules while logging exact row counts dropped per rule (empty rows, exact duplicates, malformed dates/prices, cancellations, non-positive quantities/prices, and non-product stock codes).
7. **Master Enrichment Join:** Joins transactions with the product catalog and market reference, asserting row-count preservation post-join.
8. **Parquet Materialization:** Writes the cleaned flat dataset to `processed/` and the star schema tables (`fact_sales` + 4 dimensions) to `curated/`.
9. **End-to-End Reconciliation:** Validates cross-zone row counts, total units, total revenue (to the penny), and 100% foreign-key referential integrity across all dimensions.

---

## 6. Setup & Execution Guide

### 6.1 Prepare Source Files Locally

```bash
pip install pandas openpyxl pyarrow

# 1. Download online_retail_II.xlsx from UCI and place it inside data/
# 2. Merge both yearly worksheets into a single deduplicated CSV
python retail_xlsx_to_csv.py data/online_retail_II.xlsx data/retail_sales.csv

# 3. Generate the JSON product catalog and Parquet market reference
python build_reference_data.py data/retail_sales.csv

```

*Note: `retail_xlsx_to_csv.py` resolves the 9-day overlap between the two Excel sheets by deduplicating identical 8-column rows within the overlapping window (`1,067,371 - 22,844 = 1,044,527` rows) and standardizing timestamps to ISO-8601 format (`YYYY-MM-DD HH:MM:SS`).*

### 6.2 Provision Azure Resources

Create the following resources once in the Azure Portal (names match the default notebook and SQL script parameters):

* [ ] **Resource Group:** `Depi`
* [ ] **Storage Account:** `sa1retail` (Standard LRS, **Hierarchical Namespace enabled** for ADLS Gen2)
* [ ] **Blob Containers:** `raw`, `processed`, `curated`
* [ ] **Synapse Workspace:** `ws-retail-de`
* [ ] **Apache Spark Pool:** `sparkretail` (Small: 4 vCores / 32 GB RAM, 3 nodes, autoscale disabled, auto-pause set to 5 minutes)
* [ ] **Serverless SQL Pool:** Built-in (available by default in Synapse)
* [ ] **Security Credential:** Generate a Storage Account SAS token with `Read` and `List` permissions (paste without the leading `?`)

### 6.3 Run the PySpark Pipeline

1. Upload the generated local files to the initial landing paths in the `raw` container (the notebook's landing step will archive them into dated `raw/retail/.../{yyyy}/{mm}/{dd}/` folders):
| Local File | Upload Path in `raw` Container |
| --- | --- |
| `data/retail_sales.csv` | `sales/retail_sales.csv` |
| `data/product_catalog.json` | `reference/product_catalog.json` |
| `data/market_reference.parquet` | `reference/market_reference.parquet` |


2. Open **Synapse Studio** $\rightarrow$ **Develop** $\rightarrow$ **Import** `retail_medallion_synapse.ipynb` and attach it to `sparkretail`.
3. In Cell 1, configure `STORAGE_ACCOUNT` and `SAS_TOKEN` (verify `RAW_SALES`, `RAW_CATALOG`, and `RAW_MARKETS` paths).
4. Click **Run all** *(allow ~3–5 minutes on the initial run for Spark pool cold start)*.

> **Security Reminder:** Never commit a live `SAS_TOKEN` to Git. Clear credentials before pushing notebook updates.

### 6.4 Deploy the Serverless SQL Serving Layer

In **Synapse Studio**, open a new SQL script connected to the **Built-in** Serverless SQL pool and execute `synapse_external_tables.sql` section by section:

| Section | Purpose |
| --- | --- |
| **Section 0** | Creates database `RetailLakeDW` with UTF-8 collation *(run once against `master`)* |
| **Section 1** | Configures database master key, SAS-scoped credential, external data source, and Parquet file format |
| **Section 2** | Creates the 5 external tables and runs `COUNT(*)` verification queries |
| **Section 3** | Creates 7 analytical views joining `fact_sales` with its dimensions |
| **Section 4** | Executes 8 sample business intelligence queries (`FR-21`) |

*Tip: Check the `COUNT(*)` validation in Section 2 first. `fact_sales` uses a wildcard location (`/**`) so Serverless SQL scans all daily invoice subfolders.*

---

## 7. Pipeline Results & Reconciliation

All metrics below were captured from a full end-to-end execution on the complete dataset:

### 7.1 Data Cleansing Audit (`Raw` $\rightarrow$ `Processed`)

| Cleansing Rule Applied | Rows Removed |
| --- | --- |
| Completely empty rows | `0` |
| Exact duplicate rows | `11,491` |
| Unreadable or missing invoice date | `0` |
| Missing invoice ID or stock code | `0` |
| Unreadable quantity or unit price | `0` |
| Cancellation invoices (`InvoiceNo` starting with `C`) | `19,104` |
| Quantity $\le 0$ | `3,393` |
| Negative unit price (`UnitPrice < 0`) | `5` |
| Zero unit price (`UnitPrice = 0`) | `2,621` |
| Non-merchandise stock codes (`is_product = false`) | `4,556` |
| **Total Rows Removed** | **`41,170`** |

$$\text{1,044,527 rows read} - \text{41,170 rows removed} = \mathbf{1,003,357\text{ clean sales lines}}$$

### 7.2 Warehouse Reconciliation & Business Totals

| Validation Metric | Measured Result |
| --- | --- |
| **`fact_sales` row count** | `1,003,357` |
| **`dim_product` row count** | `4,895` |
| **`dim_customer` row count** | `5,853` (`5,852` distinct customers + `1` `UNKNOWN` member) |
| **`dim_store` row count** | `43` |
| **`dim_date` row count** | `739` (continuous daily calendar from first to last invoice) |
| **Orphan foreign keys (`product`, `customer`, `store`, `date`)** | `0` (**100% Referential Integrity** — satisfies `FR-23` & `KPI-3`) |
| **Sales lines retained with missing Customer ID** | `226,761` (mapped to `customer_key = 0`) |
| **Total Units Sold** | `11,188,061` units |
| **Total Revenue** | `19,643,861.62 GBP` |

---

## 8. Key Design Decisions

* **Integer Surrogate Keys:** Fact and dimension tables join on compact integer surrogate keys (`sale_line_key`, `product_key`, `customer_key`, `store_key`) rather than raw text codes, accelerating SQL joins and isolating historical facts from attribute updates.
* **Preserving Anonymous Sales (`customer_key = 0`):** `226,761` valid transactions lacked a `CustomerID`. Rather than dropping them and understating total company revenue, they are retained and linked to an explicit `UNKNOWN` member in `dim_customer`.
* **Market-Level Store Dimension:** Since the source retailer operates exclusively online across international markets, `dim_store` models each country as a distinct market rolled up into sales regions.
* **Multi-Format Master Ingestion:** Instead of hard-coding lookup mappings inside Spark transformations, product and market attributes are ingested as independent `JSON` and `Parquet` raw sources with strict schema and coverage checks.

---

## 9. Limitations & Future Roadmap

### Current Scope Limitations

* **Full-Refresh Batch Processing:** Runs as a full rebuild without incremental watermarks or `MERGE` upserts.
* **Daily Folder Granularity:** Writing `{yyyy}/{mm}/{dd}` paths creates `739` individual day folders; `partitionBy("year", "month")` is recommended at larger scale.
* **Constructed Reference Tables & Rule-Based Categories:** `product_catalog.json` and `market_reference.parquet` are project-built reference files, and categories rely on keyword rules with an `"Uncategorised"` fallback.
* **Floating-Point Currency:** Monetary values are stored as `double` (rounded to 2 decimals) rather than fixed-precision `decimal(18,2)`.
* **Manual Execution & Plain Parquet:** The notebook is triggered manually without Synapse Pipeline scheduling, Delta Lake ACID logs, or quarantine tables for rejected records.
* **Demo-Grade Authentication:** Uses SAS tokens rather than Managed Identity / Microsoft Entra ID pass-through and Azure Key Vault.

### Planned Next Steps

1. **Orchestration:** Wrap the notebook in a scheduled **Synapse Pipeline** with event triggers, retries, and failure alerts.
2. **Delta Lake Upgrade (`FR-13`):** Convert `curated/` tables to **Delta Lake** to enable ACID transactions, schema evolution, and time travel.
3. **Incremental Ingestion & Quarantine:** Add watermark-based incremental loads and route rejected records to a dedicated `quarantine/` zone (`FR-14`).
4. **Production Hardening:** Migrate currency columns to `decimal(18,2)`, replace SAS tokens with **Managed Identity**, and connect **Power BI** to the SQL serving views.

---

## 10. Project Team

| Team Member | Primary Role |
| --- | --- |
| **Maher Ahmed** | Project Manager & Documentation Lead |
| **Ahmed Hussein** | Cloud Infrastructure & Storage Lead |
| **Rana Mohamed** | PySpark ETL Engineer (Ingestion & Cleansing) |
| **Eyad Ahmed** | PySpark ETL Engineer (Curation, Delta Lake & Pipelines) |
| **Manar Montaser** | Data Warehouse & SQL Modeling Lead |
| **Ahmed Osama** | Data Quality, Governance & Monitoring Engineer |

---

## 11. References

* **UCI Online Retail II Dataset (CC BY 4.0):** [https://archive.ics.uci.edu/dataset/502/online+retail+ii](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
* **Apache Spark Pool Configurations in Synapse:** [https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-pool-configurations](https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-pool-configurations)
* **Access ADLS Gen2 from Spark:** [https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-secure-credentials-with-tokenlibrary](https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-secure-credentials-with-tokenlibrary)
* **Query Parquet Files with Serverless SQL Pool:** [https://learn.microsoft.com/azure/synapse-analytics/sql/query-parquet-files](https://learn.microsoft.com/azure/synapse-analytics/sql/query-parquet-files)
* **External Tables in Synapse SQL:** [https://learn.microsoft.com/azure/synapse-analytics/sql/develop-tables-external-tables](https://learn.microsoft.com/azure/synapse-analytics/sql/develop-tables-external-tables)
* **Storage Access Control for Serverless SQL:** [https://learn.microsoft.com/azure/synapse-analytics/sql/develop-storage-files-storage-access-control](https://learn.microsoft.com/azure/synapse-analytics/sql/develop-storage-files-storage-access-control)
* **Access Control Model in ADLS Gen2:** [https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-access-control-model](https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-access-control-model)
* **Medallion Lakehouse Architecture:** [https://learn.microsoft.com/azure/databricks/lakehouse/medallion](https://learn.microsoft.com/azure/databricks/lakehouse/medallion)
* **Delta Lake Documentation:** [https://docs.delta.io/](https://docs.delta.io/)

```

```
