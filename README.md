# Cloud Retail Data Lake & Data Warehouse on Microsoft Azure

A batch data platform built on Azure Data Lake Storage Gen2, Azure Synapse Analytics, PySpark and T-SQL. Three raw files in three formats (CSV, JSON, Parquet) land in a medallion lake, are cleaned and joined in a Synapse Spark notebook, are modelled into a Kimball star schema, and are served to SQL consumers through Synapse serverless external tables and views.

**Course:** DEPI Round 5, Data Engineering Capstone
**Project documentation:** [Cloud_Retail_Data_Lake_DWH_Documentation.pdf](Cloud_Retail_Data_Lake_DWH_Documentation.pdf)
**Architecture diagram:** [infographic, JPEG](docs/diagrams/Project-Infographic.jpeg) | [infographic, PDF](docs/diagrams/Project-Infographic.pdf)

| | |
|---|---|
| Source data | UCI Online Retail II, 1,044,527 sales lines after de-duplication |
| Formats ingested | CSV (transactions), JSON (product catalog), Parquet (market reference) |
| Lake | ADLS Gen2, zones `raw` -> `processed` -> `curated` |
| Processing | PySpark in a Synapse Spark pool, batch only |
| Serving | Synapse serverless SQL pool: 5 external tables, 7 views |
| Model | `Fact_Sales` plus `Dim_Product`, `Dim_Customer`, `Dim_Store`, `Dim_Date` |

---

## 1. Architecture

```
        source files                   Azure Data Lake Storage Gen2                 serving
 +------------------------+      +---------------------------------------+      +-----------------+
 | retail_sales.csv       |      | raw/       processed/      curated/   |      | Synapse         |
 | product_catalog.json   | ---> | untouched  joined and      star schema| ---> | serverless SQL  |
 | market_reference.parq. |      | copy       cleaned         (Parquet)  |      | ext. tables +   |
 +------------------------+      +---------------------------------------+      | views           |
                                          ^                                      +-----------------+
                                          |
                              Synapse Spark pool, PySpark notebook
                              (read with explicit schemas, clean, model, write)
```

Each zone has one job, so a wrong number can be traced backwards:

| Zone | Contents | Written by |
|---|---|---|
| `raw` | the three source files, byte for byte as they arrived, in dated folders | upload, then the notebook's landing step |
| `processed` | the three files joined and cleaned into one flat Parquet dataset | the notebook |
| `curated` | the star schema: `fact_sales` and four dimensions, partitioned by invoice date | the notebook |

Folder taxonomy (requirement FR-04): `/{zone}/{domain}/{dataset}/{yyyy}/{mm}/{dd}/`

```
raw/retail/sales_csv/{load date}/retail_sales.csv
raw/retail/product_catalog/{load date}/product_catalog.json
raw/retail/market_reference/{load date}/market_reference.parquet
processed/retail/sales_clean/{run date}/*.parquet
curated/retail/fact_sales/{invoice date}/*.parquet
curated/retail/dim_product/*.parquet
curated/retail/dim_customer/*.parquet
curated/retail/dim_store/*.parquet
curated/retail/dim_date/*.parquet
```

---

## 2. The data

### 2.1 Transactions: real, public, cited

`retail_sales.csv` is the **Online Retail II** dataset from the UCI Machine Learning Repository (dataset 502): every invoice line from a UK-based, registered, non-store online gift retailer, from 1 December 2009 to 9 December 2011. 1,067,371 rows across two worksheets, one per year. The eight columns are `InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID` and `Country`.

- Dataset page: <https://archive.ics.uci.edu/dataset/502/online+retail+ii>
- DOI: <https://doi.org/10.24432/C5CG6D>
- Licence: **Creative Commons Attribution 4.0 International (CC BY 4.0)**
- Citation: Chen, D. (2012). Online Retail II [Dataset]. UCI Machine Learning Repository.

The data is dirty in the ways real sales data is dirty: cancellations (invoices beginning with `C`), returns and negative quantities, zero prices, adjustment and postage codes, missing customer ids, and nine days of trading that appear in both yearly worksheets.

### 2.2 Product catalog and market reference: constructed, and described as such

The published dataset has only the eight columns on each invoice line. It has no product master, no category, no store and no region, which are exactly the attributes the documented star schema needs for `Dim_Product` and `Dim_Store`.

So the pipeline ingests two more raw files, in the other two required formats, to stand in for the retailer's other source systems:

| File | Format | Rows | What it carries | Where it comes from |
|---|---|---|---|---|
| `product_catalog.json` | JSON | 5,304 | stock code, product name, category, `is_product` flag | derived from the sales file by `build_reference_data.py` |
| `market_reference.parquet` | Parquet | 43 | country, store id, store name, region | a written country-to-market mapping, exported by `build_reference_data.py` |

These two files are **reference data built for this project, not records from a real product or store system**. What is derived, and how:

| Attribute | Derivation |
|---|---|
| `description` | the most recent real description for that stock code in the sales file; data-entry notes such as "check" or "damaged" are skipped |
| `is_product` | false for stock codes that are not goods: postage, carriage, manual adjustments, discounts, samples, bank charges, marketplace fees, charity commission, bad-debt adjustments, test products, gift vouchers |
| `category` | keyword rules over the description, because the dataset has no category. Codes whose description matches no rule fall back to "Uncategorised" |
| `store_id`, `store_name`, `region` | a country-to-market mapping written for this project. Each country is one market, because this retailer sells online only |

Two coverage rules keep the master data honest, and the notebook checks both on every run:

1. every stock code in the sales file resolves to exactly one catalog row;
2. every country in the sales file resolves to exactly one market row.

If either check fails, the run stops. That is the same contract a real pipeline has with master data.

---

## 3. Repository layout

```
.
|-- README.md
|-- Cloud_Retail_Data_Lake_DWH_Documentation.pdf   official project documentation (v1.0)
|-- retail_medallion_synapse.ipynb                 the pipeline: PySpark notebook for Synapse Spark
|-- synapse_external_tables.sql                    SQL layer: database, credential, external tables, views, queries
|-- retail_xlsx_to_csv.py                          step 0: two-sheet workbook -> one CSV
|-- build_reference_data.py                        step 0: builds the JSON catalog and the Parquet markets
|-- data/                                          generated locally, not committed
|   |-- online_retail_II.xlsx                      the download from UCI (43.5 MB)
|   |-- retail_sales.csv                           output of retail_xlsx_to_csv.py
|   |-- product_catalog.json                      output of build_reference_data.py
|   `-- market_reference.parquet                  output of build_reference_data.py
`-- docs/
    `-- diagrams/
        |-- Project-Infographic.jpeg              one-page architecture and results summary
        |-- Project-Infographic.pdf               the same infographic, print quality
        `-- README.md
```

`data/` holds the 43.5 MB workbook and the three files generated from it. They are rebuilt by the two scripts below and are deliberately kept out of the repository.

---

## 4. Data model

A star schema: one fact table in the middle, four dimensions around it. The fact table stores keys and measures. Descriptive attributes live in the dimensions, once each.

```
      dim_date                  dim_product
  (one row per day)         (one row per product)
            \                     /
             \                   /
              +--- fact_sales ---+
             /                   \
      dim_customer              dim_store
  (one row per customer)   (one row per market)
```

### `fact_sales`, grain: one row per invoice line

| Column | Type | Meaning |
|---|---|---|
| `sale_line_key` | bigint | surrogate key for the line |
| `invoice_id` | varchar | receipt number from the source system |
| `invoice_line` | bigint | line number inside that receipt |
| `invoice_date` | date | used to write one folder per day |
| `invoice_hour` | int | hour the order was taken |
| `date_key` | int | joins to `dim_date` (20101201 = 1 December 2010) |
| `product_key` | bigint | joins to `dim_product` |
| `customer_key` | bigint | joins to `dim_customer`, 0 means unknown customer |
| `store_key` | bigint | joins to `dim_store` |
| `quantity` | bigint | units sold on the line |
| `unit_price` | double | price per unit, sterling |
| `line_amount` | double | quantity x unit price, rounded to 2 decimals |

### Dimensions

| Table | Columns | Built from |
|---|---|---|
| `dim_product` | `product_key`, `product_id`, `product_name`, `category`, `first_sold_date`, `last_sold_date`, `avg_unit_price` | the JSON catalog, plus sales statistics |
| `dim_customer` | `customer_key`, `customer_id`, `customer_country` | the sales file, plus an unknown member |
| `dim_store` | `store_key`, `store_id`, `store_name`, `region`, `country` | the Parquet market reference |
| `dim_date` | `date_key`, `date`, `year_number`, `quarter_number`, `month_number`, `month_name`, `day_of_month`, `day_of_week`, `day_name`, `is_weekend` | generated, one row per calendar day |

---

## 5. What the pipeline does

`retail_medallion_synapse.ipynb` runs in a Synapse Spark pool and prints what it did at each step:

1. Lands the three raw files in dated folders under `raw/retail/`, so every load keeps its own copy.
2. Checks the CSV header against the declared eight-column schema and stops, naming any missing column.
3. Reads the JSON catalog with its own explicit schema, and proves the stock code key is unique before it is used in a join.
4. Reads the Parquet market reference with its own explicit schema, comparing the file's schema against the declared one first.
5. Proves the master data covers the transactions: every stock code and every country must resolve, or the run stops.
6. Cleans, counting every rule that removed a row: empty rows, exact duplicates, unreadable dates and prices, cancellations, returns, zero and negative prices, non-product stock codes.
7. Joins the two master files and checks that the join did not change the row count.
8. Writes the processed Parquet dataset, the four dimensions and the fact table.
9. Reconciles: row counts per zone, total quantity, total revenue to the cent, and every key in `fact_sales` against its dimension. A failure stops the run.

Schemas are declared, never inferred (requirement FR-07), and raw files are never modified (FR-03, FR-06).

---

## 6. How to run it

### 6.1 Build the three raw files (on your own machine)

```bash
pip install pandas openpyxl pyarrow

# 1. download online_retail_II.xlsx from the UCI page above and put it in data/
# 2. two worksheets -> one CSV
python retail_xlsx_to_csv.py data/online_retail_II.xlsx data/retail_sales.csv

# 3. build the JSON catalog and the Parquet market reference from that CSV
python build_reference_data.py data/retail_sales.csv
```

The converter handles the nine days of overlap between the two worksheets: inside that shared window only, a line identical on all eight columns is kept once. It prints the number it collapsed (22,844) and the arithmetic that proves the row count: 1,067,371 - 22,844 = 1,044,527. Dates are written as ISO text (`2010-12-01 08:26:00`), because day-first and month-first files are the classic silent corruption.

### 6.2 Create the Azure resources

Done once in the portal. The names below are the ones the notebook and the SQL script expect.

- [ ] Resource group `Depi`
- [ ] Storage account `sa1retail`, Standard LRS, **hierarchical namespace enabled** (this is what makes it Data Lake Gen2)
- [ ] Containers `raw`, `processed`, `curated`
- [ ] Synapse workspace `ws-retail-de`, in a region that allows SQL server provisioning for the subscription
- [ ] Spark pool `sparkretail`, node size Small (4 vCore / 32 GB), 3 nodes, autoscale off, auto-pause after 5 minutes
- [ ] The serverless SQL pool is built in and needs no creation
- [ ] A SAS token on the storage account with Read and List, pasted into the notebook and the SQL script without the leading `?`

### 6.3 Run the notebook

1. Upload the three files to the `raw` container:

   | Local file | Path in `raw` |
   |---|---|
   | `data/retail_sales.csv` | `sales/retail_sales.csv` |
   | `data/product_catalog.json` | `reference/product_catalog.json` |
   | `data/market_reference.parquet` | `reference/market_reference.parquet` |

2. In Synapse Studio, **Develop**, **Import** `retail_medallion_synapse.ipynb`, language PySpark, attached to `sparkretail`.
3. In the first cell set `STORAGE_ACCOUNT` and `SAS_TOKEN`, and check `RAW_SALES`, `RAW_CATALOG`, `RAW_MARKETS` if your folder names differ. Nothing else needs editing.
4. **Run all**. The first run takes a few minutes because the pool has to start.

Keep the SAS token out of Git. Set it at run time and do not commit a notebook that contains a live token.

### 6.4 Create the SQL layer

In Synapse Studio, open a new SQL script against the **Built-in** serverless pool and run `synapse_external_tables.sql` in order:

| Section | What it creates |
|---|---|
| 0 | database `RetailLakeDW` with UTF-8 collation (run once, connected to `master`) |
| 1 | master key, SAS credential, data source, Parquet file format |
| 2 | five external tables, then a `COUNT(*)` check on each |
| 3 | seven views that join the star schema and label the keys |
| 4 | eight report queries, the sample analytical queries required by FR-21 |

The `COUNT(*)` check in section 2 is the one to look at first: if it errors or returns zero, the problem is the path or the credential, not the SQL. The fact table's location ends in `/**`, which is what makes serverless SQL scan the dated subfolders.

---

## 7. Results on the real data

Measured by running the delivered notebook end to end on the full dataset, not on a sample.

### Cleaning, with every removed row accounted for

| Rule | Rows removed |
|---|---|
| completely empty rows | 0 |
| exact duplicate rows | 11,491 |
| unreadable or missing invoice date | 0 |
| missing invoice id or stock code | 0 |
| unreadable quantity or price | 0 |
| cancellations (invoice begins with `C`) | 19,104 |
| quantity of zero or less | 3,393 |
| negative unit price | 5 |
| zero unit price | 2,621 |
| stock codes that are not goods | 4,556 |
| **total removed** | **41,170** |

1,044,527 rows read - 41,170 removed = **1,003,357 cleaned lines** written to `processed` and to `fact_sales`.

### Row counts and reconciliation

| Check | Result |
|---|---|
| `fact_sales` rows | 1,003,357 |
| `dim_product` rows | 4,895 |
| `dim_customer` rows | 5,853 (5,852 customers plus the unknown member) |
| `dim_store` rows | 43 |
| `dim_date` rows | 739 (every day from the first to the last invoice) |
| product keys in the fact table that are missing from `dim_product` | 0 |
| customer keys in the fact table that are missing from `dim_customer` | 0 |
| store keys in the fact table that are missing from `dim_store` | 0 |
| total quantity | 11,188,061 units |
| total revenue | 19,643,861.62 GBP |
| sales lines kept with no customer id | 226,761 |

Referential integrity is 100% in all three directions, which is what requirement FR-23 and KPI-3 ask for.

---

## 8. Design decisions worth knowing

- **Surrogate keys.** The fact table stores small integers, not text codes. Integers join faster, take less space, and let a product change its name or category without rewriting history.
- **An unknown customer, key 0.** 226,761 sales lines carry no customer id. Dropping them would make revenue quietly smaller than the till total, so they are kept and point at the unknown member of `dim_customer`.
- **The store dimension is a market dimension.** This retailer has no stores, it has countries. `dim_store` keeps the documented shape, one row per country, with the sales region rolled up.
- **Master data arrives as raw files, not as hard-coded columns.** The missing product and market attributes are supplied as two more raw files in the other two required formats, then joined and checked like any other source. That is also why the pipeline is a genuine three-format ingestion rather than a CSV job with extra columns.

---

## 9. Limitations and next steps

Honest scope, so nothing here is oversold:

- **Batch only, full rebuild per run.** No incremental load, no watermark, no `MERGE`. Every run rebuilds the curated tables.
- **One Spark job per invoice day.** That is the cost of plain `{yyyy}/{mm}/{dd}` folder names: 739 day folders. `partitionBy` is the change to make at larger volume.
- **The two master files are constructed.** They cover every stock code and country in the facts, but they are reference data built for this project, not records from a real product or store system.
- **Category is a keyword rule.** Codes whose description matches no rule fall back to "Uncategorised". A real catalog would carry a vendor category.
- **Money stored as `double`.** Currency should be `decimal(18,2)`. Every line is rounded to two decimals and the totals reconcile, but `double` is the wrong type for money in production.
- **No orchestration.** The notebook is run by hand. No pipeline, no schedule, no trigger on file arrival, no retry, no alerting.
- **Plain Parquet, no Delta Lake.** No transaction log, no time travel, no safe concurrent writers. Delta on the curated zone is the documented optional extension (FR-13).
- **Security is demo grade.** A SAS token in a notebook and a SQL credential. Production would use managed identity or Entra pass-through, Key Vault, and row-level security.
- **No CI/CD.** No automated test or deployment pipeline.

Next steps, in the order they would pay off: a Synapse pipeline to trigger the notebook on file arrival with retry and alerts; Delta Lake on `curated`; incremental loads with a watermark; `decimal(18,2)` for money; a quarantine zone for rejected rows instead of dropping them; managed identity instead of SAS; a Power BI report on the views.

---

## 10. Project team

From the official project documentation, v1.0:

| Team member | Role |
|---|---|
| Maher Ahmed | Project Manager and Documentation Lead |
| Ahmed Hussein | Cloud Infrastructure and Storage Lead |
| Rana Mohamed | PySpark ETL Engineer, ingestion and cleansing |
| Eyad Ahmed | PySpark ETL Engineer, curation, Delta Lake and pipelines |
| Manar Montaser | Data Warehouse and SQL Modeling Lead |
| Ahmed Osama | Data Quality, Governance and Monitoring Engineer |

---

## 11. References

- Online Retail II dataset, UCI Machine Learning Repository (CC BY 4.0): <https://archive.ics.uci.edu/dataset/502/online+retail+ii>
- Apache Spark pool configurations in Synapse: <https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-pool-configurations>
- Access ADLS Gen2 from Spark with a SAS token: <https://learn.microsoft.com/azure/synapse-analytics/spark/apache-spark-secure-credentials-with-tokenlibrary>
- Query Parquet files with serverless SQL pool: <https://learn.microsoft.com/azure/synapse-analytics/sql/query-parquet-files>
- Use external tables with Synapse SQL: <https://learn.microsoft.com/azure/synapse-analytics/sql/develop-tables-external-tables>
- Storage access control for serverless SQL pool: <https://learn.microsoft.com/azure/synapse-analytics/sql/develop-storage-files-storage-access-control>
- Access control model in ADLS Gen2: <https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-access-control-model>
- Medallion lakehouse architecture: <https://learn.microsoft.com/azure/databricks/lakehouse/medallion>
- Delta Lake documentation: <https://docs.delta.io/>
