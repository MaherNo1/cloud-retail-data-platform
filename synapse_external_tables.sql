/* ============================================================================
   synapse_external_tables.sql
   Stage 2 of the retail data lake: make the Parquet files the notebook wrote to
   the curated zone queryable with SQL, build the star-schema views on top, and
   answer the business questions for the report.

   WHAT THIS SITS ON TOP OF
     retail_medallion_synapse.ipynb reads three raw files (CSV, JSON, Parquet) and
     writes one star schema to the curated container:

         curated/retail/fact_sales/{yyyy}/{mm}/{dd}/   (Parquet files)
         curated/retail/dim_product/   (Parquet files)
         curated/retail/dim_customer/   (Parquet files)
         curated/retail/dim_store/   (Parquet files)
         curated/retail/dim_date/   (Parquet files)

     The column names and types below are the ones the notebook's own schemas
     declare, so nothing here has to be guessed: FACT_SCHEMA, PROCESSED_SCHEMA and
     the dimension builds are the source of truth.

   HOW IT AUTHENTICATES - READ THIS BEFORE YOU EDIT ANYTHING
     Nothing in this file holds a secret. There is no SAS token, no account key,
     and no CREATE DATABASE SCOPED CREDENTIAL. The external data source has no
     CREDENTIAL clause, so every query runs as the user who runs it: Entra
     passthrough, the same way the notebook reaches the lake.

     If a query fails with 401 or 403, the fix is to give your account the
     **Storage Blob Data Reader** role on the storage account (portal -> storage
     account -> Access control (IAM) -> Add role assignment), not to paste a token
     into this file.

   ENDPOINTS
     Serverless SQL cannot read abfss:// URIs. Everything here uses the HTTPS form
     of the same DFS endpoint: https://sa1retail.dfs.core.windows.net/...

   WHERE TO RUN IT
     Synapse Studio -> Develop -> + -> SQL script -> "Connect to" the **Built-in**
     pool (that is the serverless SQL pool, not a dedicated one).

   ORDER MATTERS
     Section 0 creates the database: run it once while connected to the **master**
     database. Sections 1-3 build the objects inside the new database. Section 4 is
     the queries you screenshot for the report, and the last one is the proof that
     the whole layer works.
   ============================================================================ */


/* ----------------------------------------------------------------------------
   0. THE DATABASE

   A serverless SQL pool has no storage of its own. Everything it "holds" is
   metadata: database, external data source, external tables, views. The data stays
   in the lake, so this database is instant to create and free while it sits idle,
   and dropping it never deletes a single Parquet file.

   Run this block while the database dropdown says "master".
   ---------------------------------------------------------------------------- */

CREATE DATABASE RetailLakeDW;
GO
-- Running it twice gives "Database 'RetailLakeDW' already exists". That is not an
-- error you need to fix: it means step 0 is already done.

USE RetailLakeDW;
GO

-- Parquet stores text as UTF-8. If the database collation is a Windows one,
-- accented product names come back as garbage or throw a conversion error. Set the
-- UTF-8 collation once, before creating anything.
ALTER DATABASE CURRENT COLLATE Latin1_General_100_BIN2_UTF8;
GO


/* ----------------------------------------------------------------------------
   0b. STARTING OVER

   Uncomment and run this whole block to rebuild after changing the Parquet files.
   Views first, then tables, then the plumbing, because of the dependencies.

   DROP VIEW IF EXISTS dbo.vw_order_hour;
   DROP VIEW IF EXISTS dbo.vw_customer_repeat_rate;
   DROP VIEW IF EXISTS dbo.vw_weekday_split;
   DROP VIEW IF EXISTS dbo.vw_store_performance;
   DROP VIEW IF EXISTS dbo.vw_category_performance;
   DROP VIEW IF EXISTS dbo.vw_product_performance;
   DROP VIEW IF EXISTS dbo.vw_monthly_revenue;
   DROP VIEW IF EXISTS dbo.vw_sales_enriched;
   DROP EXTERNAL TABLE IF EXISTS dbo.fact_sales;
   DROP EXTERNAL TABLE IF EXISTS dbo.dim_date;
   DROP EXTERNAL TABLE IF EXISTS dbo.dim_product;
   DROP EXTERNAL TABLE IF EXISTS dbo.dim_customer;
   DROP EXTERNAL TABLE IF EXISTS dbo.dim_store;
   DROP EXTERNAL FILE FORMAT IF EXISTS ParquetFormat;
   DROP EXTERNAL DATA SOURCE IF EXISTS RetailLake;
   ---------------------------------------------------------------------------- */


/* ----------------------------------------------------------------------------
   1. PLUMBING: a data source and a file format

   Two objects, no credentials. The data source is the door; it carries no key
   because the door opens with the identity of whoever runs the query.

   If your storage account is not called sa1retail, change the name here and
   nowhere else: every table location below is relative to this address.
   ---------------------------------------------------------------------------- */

CREATE EXTERNAL DATA SOURCE RetailLake
WITH (
    LOCATION = 'https://sa1retail.dfs.core.windows.net/curated'
);
GO

-- The compression Spark wrote. Snappy is Spark's default Parquet codec.
CREATE EXTERNAL FILE FORMAT ParquetFormat
WITH (
    FORMAT_TYPE = PARQUET,
    DATA_COMPRESSION = 'org.apache.hadoop.io.compress.SnappyCodec'
);
GO


/* ----------------------------------------------------------------------------
   2. EXTERNAL TABLES

   An external table is a saved definition: "these columns, that folder, this
   format". No data is copied. Every query reads the files in the folder, which is
   why a table must point at a FOLDER and never at a single file.

   Two rules that decide whether these work:

   1. Column names must match the Parquet column names exactly. Serverless SQL maps
      by NAME, not by position. A renamed column comes back all NULL.
   2. The fact table's location ends with the double-star wildcard: that is what makes serverless SQL walk
      the dated subfolders (2009/12/01/...) instead of stopping at the top folder.

   The column list is the documented model: Fact_Sales plus Dim_Product,
   Dim_Customer, Dim_Store and Dim_Date. The category in Dim_Product came from the
   JSON catalog and the region in Dim_Store from the Parquet market reference,
   which the notebook joined in - that is why those attributes exist at all.
   ---------------------------------------------------------------------------- */

CREATE EXTERNAL TABLE dbo.dim_date (
    date_key        INT,
    [date]          DATE,
    year_number     INT,
    quarter_number  INT,
    month_number    INT,
    month_name      VARCHAR(20),
    day_of_month    INT,
    day_of_week     INT,
    day_name        VARCHAR(20),
    is_weekend      INT
)
WITH (
    LOCATION = '/retail/dim_date/',
    DATA_SOURCE = RetailLake,
    FILE_FORMAT = ParquetFormat
);
GO

CREATE EXTERNAL TABLE dbo.dim_product (
    product_key     INT,
    product_id      VARCHAR(50),
    product_name    VARCHAR(200),
    category        VARCHAR(100),
    first_sold_date DATE,
    last_sold_date  DATE,
    avg_unit_price  FLOAT
)
WITH (
    LOCATION = '/retail/dim_product/',
    DATA_SOURCE = RetailLake,
    FILE_FORMAT = ParquetFormat
);
GO

CREATE EXTERNAL TABLE dbo.dim_customer (
    customer_key     INT,
    customer_id      VARCHAR(50),
    customer_country VARCHAR(100)
)
WITH (
    LOCATION = '/retail/dim_customer/',
    DATA_SOURCE = RetailLake,
    FILE_FORMAT = ParquetFormat
);
GO

CREATE EXTERNAL TABLE dbo.dim_store (
    store_key   INT,
    store_id    VARCHAR(50),
    store_name  VARCHAR(200),
    region      VARCHAR(100),
    country     VARCHAR(100)
)
WITH (
    LOCATION = '/retail/dim_store/',
    DATA_SOURCE = RetailLake,
    FILE_FORMAT = ParquetFormat
);
GO

-- The fact table. One row per sale line, keys and measures only.
-- The notebook wrote it into one folder per invoice day, so LOCATION ends in /**.
CREATE EXTERNAL TABLE dbo.fact_sales (
    sale_line_key  BIGINT,
    invoice_id     VARCHAR(50),
    invoice_line   BIGINT,
    invoice_date   DATE,
    invoice_hour   INT,
    date_key       INT,
    product_key    BIGINT,
    customer_key   BIGINT,
    store_key      BIGINT,
    quantity       BIGINT,
    unit_price     FLOAT,
    line_amount    FLOAT
)
WITH (
    LOCATION = '/retail/fact_sales/**',
    DATA_SOURCE = RetailLake,
    FILE_FORMAT = ParquetFormat
);
GO


/* ----------------------------------------------------------------------------
   2b. FIRST CHECK: can SQL see the files at all?

   Run this before the views. If it errors, or returns 0 for a table, the problem
   is the path or the permission, not your SQL: check the container and folder
   names, then check that your account has Storage Blob Data Reader on the storage
   account.

   Expected, from the run of the notebook on the full sales file:
       dim_date      739
       dim_product  4,895
       dim_customer 5,853
       dim_store       43
       fact_sales  1,003,357
   ---------------------------------------------------------------------------- */

SELECT 'dim_date' AS table_name, COUNT_BIG(*) AS row_count FROM dbo.dim_date
UNION ALL SELECT 'dim_product',  COUNT_BIG(*) FROM dbo.dim_product
UNION ALL SELECT 'dim_customer', COUNT_BIG(*) FROM dbo.dim_customer
UNION ALL SELECT 'dim_store',    COUNT_BIG(*) FROM dbo.dim_store
UNION ALL SELECT 'fact_sales',   COUNT_BIG(*) FROM dbo.fact_sales;
GO

-- If a DATE column comes back NULL for every row, the files hold a timestamp where
-- the table declares a DATE. Look at what the files actually contain, then match
-- the declaration to it:
--     SELECT TOP (1) * FROM OPENROWSET(BULK 'retail/fact_sales/2009/12/01/*.parquet',
--         DATA_SOURCE = 'RetailLake', FORMAT = 'PARQUET') AS r;

-- Optional but recommended once the tables work: statistics let the engine skip
-- files it does not need.
-- CREATE STATISTICS st_fact_sales_date ON dbo.fact_sales (date_key) WITH FULLSCAN;
-- CREATE STATISTICS st_fact_sales_product ON dbo.fact_sales (product_key) WITH FULLSCAN;
-- GO


/* ----------------------------------------------------------------------------
   3. VIEWS

   The fact table holds numbers and keys. Nobody wants to read "product_key 7".
   These views put the names back and are what the report queries use.
   ---------------------------------------------------------------------------- */

-- One wide table: every sale line with its date, product, customer and market.
CREATE OR ALTER VIEW dbo.vw_sales_enriched
AS
SELECT
    f.sale_line_key,
    f.invoice_id,
    f.invoice_line,
    d.[date]          AS invoice_date,
    f.invoice_hour,
    d.year_number,
    d.quarter_number,
    d.month_number,
    d.month_name,
    d.day_name,
    d.is_weekend,
    p.product_id,
    p.product_name,
    p.category,
    c.customer_id,
    c.customer_country,
    s.store_id,
    s.store_name,
    s.region,
    f.quantity,
    f.unit_price,
    f.line_amount
FROM dbo.fact_sales    AS f
JOIN dbo.dim_date      AS d ON d.date_key     = f.date_key
JOIN dbo.dim_product   AS p ON p.product_key  = f.product_key
JOIN dbo.dim_customer  AS c ON c.customer_key = f.customer_key
JOIN dbo.dim_store     AS s ON s.store_key    = f.store_key;
GO

-- Revenue, order count and average order value per month, plus growth on the
-- previous month.
CREATE OR ALTER VIEW dbo.vw_monthly_revenue
AS
WITH monthly AS (
    SELECT
        d.year_number,
        d.month_number,
        d.month_name,
        SUM(f.line_amount)             AS revenue,
        COUNT(DISTINCT f.invoice_id)   AS orders,
        SUM(f.quantity)                AS units_sold
    FROM dbo.fact_sales AS f
    JOIN dbo.dim_date   AS d ON d.date_key = f.date_key
    GROUP BY d.year_number, d.month_number, d.month_name
)
SELECT
    year_number,
    month_number,
    month_name,
    revenue,
    orders,
    units_sold,
    CAST(revenue / NULLIF(orders, 0) AS DECIMAL(18, 2)) AS avg_order_value,
    CAST(100.0 * (revenue - LAG(revenue) OVER (ORDER BY year_number, month_number))
         / NULLIF(LAG(revenue) OVER (ORDER BY year_number, month_number), 0)
         AS DECIMAL(10, 2))                             AS month_over_month_pct
FROM monthly;
GO

-- Every product with its revenue and its share of the total.
CREATE OR ALTER VIEW dbo.vw_product_performance
AS
WITH per_product AS (
    SELECT
        p.product_id,
        p.product_name,
        p.category,
        SUM(f.quantity)    AS units_sold,
        SUM(f.line_amount) AS revenue,
        COUNT(DISTINCT f.invoice_id) AS orders
    FROM dbo.fact_sales  AS f
    JOIN dbo.dim_product AS p ON p.product_key = f.product_key
    GROUP BY p.product_id, p.product_name, p.category
)
SELECT
    product_id,
    product_name,
    category,
    units_sold,
    orders,
    revenue,
    CAST(100.0 * revenue / SUM(revenue) OVER () AS DECIMAL(10, 2)) AS pct_of_total_revenue,
    RANK() OVER (ORDER BY revenue DESC)                            AS revenue_rank
FROM per_product;
GO

-- Revenue by category: the question the JSON product catalog was added to answer.
CREATE OR ALTER VIEW dbo.vw_category_performance
AS
SELECT
    p.category,
    COUNT(DISTINCT p.product_id)               AS products,
    SUM(f.quantity)                            AS units_sold,
    COUNT(DISTINCT f.invoice_id)               AS orders,
    CAST(SUM(f.line_amount) AS DECIMAL(18, 2)) AS revenue,
    CAST(100.0 * SUM(f.line_amount) / SUM(SUM(f.line_amount)) OVER ()
         AS DECIMAL(10, 2))                    AS pct_of_total_revenue
FROM dbo.fact_sales   AS f
JOIN dbo.dim_product  AS p ON p.product_key = f.product_key
GROUP BY p.category;
GO

-- Revenue by market (the store dimension, built from the Parquet market
-- reference) with its share of the total.
CREATE OR ALTER VIEW dbo.vw_store_performance
AS
WITH per_store AS (
    SELECT
        s.store_id,
        s.store_name,
        s.region,
        SUM(f.line_amount)           AS revenue,
        COUNT(DISTINCT f.invoice_id) AS orders,
        SUM(f.quantity)              AS units_sold
    FROM dbo.fact_sales AS f
    JOIN dbo.dim_store  AS s ON s.store_key = f.store_key
    GROUP BY s.store_id, s.store_name, s.region
)
SELECT
    store_id,
    store_name,
    region,
    revenue,
    orders,
    units_sold,
    CAST(revenue / NULLIF(orders, 0) AS DECIMAL(18, 2))            AS avg_order_value,
    CAST(100.0 * revenue / SUM(revenue) OVER () AS DECIMAL(10, 2)) AS pct_of_total_revenue
FROM per_store;
GO

-- How many customers bought once, a few times, or many times. This is the
-- question a retail manager actually asks: are we keeping people?
CREATE OR ALTER VIEW dbo.vw_customer_repeat_rate
AS
WITH per_customer AS (
    SELECT
        c.customer_key,
        c.customer_id,
        COUNT(DISTINCT f.invoice_id) AS invoices,
        SUM(f.line_amount)           AS revenue
    FROM dbo.fact_sales   AS f
    JOIN dbo.dim_customer AS c ON c.customer_key = f.customer_key
    GROUP BY c.customer_key, c.customer_id
),
bucketed AS (
    SELECT
        CASE
            WHEN invoices = 1        THEN '1 invoice'
            WHEN invoices <= 4       THEN '2-4 invoices'
            ELSE '5 or more invoices'
        END AS invoice_bucket,
        CASE
            WHEN invoices = 1        THEN 1
            WHEN invoices <= 4       THEN 2
            ELSE 3
        END AS bucket_order,
        revenue
    FROM per_customer
)
SELECT
    invoice_bucket,
    COUNT(*)                                    AS customers,
    CAST(AVG(revenue) AS DECIMAL(18, 2))        AS avg_revenue_per_customer,
    CAST(SUM(revenue) AS DECIMAL(18, 2))        AS total_revenue,
    CAST(100.0 * COUNT(*) / SUM(COUNT(*)) OVER () AS DECIMAL(10, 2)) AS pct_of_customers
FROM bucketed
GROUP BY invoice_bucket, bucket_order;
GO

-- Weekend versus weekday, the classic first cut of a retail dataset.
CREATE OR ALTER VIEW dbo.vw_weekday_split
AS
SELECT
    CASE WHEN d.is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(DISTINCT f.invoice_id)                        AS orders,
    SUM(f.line_amount)                                  AS revenue,
    CAST(AVG(f.line_amount) AS DECIMAL(18, 2))          AS avg_line_value,
    CAST(SUM(f.line_amount) / COUNT(DISTINCT f.invoice_id) AS DECIMAL(18, 2)) AS avg_order_value
FROM dbo.fact_sales AS f
JOIN dbo.dim_date   AS d ON d.date_key = f.date_key
GROUP BY CASE WHEN d.is_weekend = 1 THEN 'Weekend' ELSE 'Weekday' END;
GO

-- When in the day do people order? Only possible because the notebook keeps the
-- time of day from the source, not just the date.
CREATE OR ALTER VIEW dbo.vw_order_hour
AS
SELECT
    f.invoice_hour,
    COUNT(DISTINCT f.invoice_id)               AS orders,
    COUNT_BIG(*)                               AS sale_lines,
    CAST(SUM(f.line_amount) AS DECIMAL(18, 2)) AS revenue
FROM dbo.fact_sales AS f
GROUP BY f.invoice_hour;
GO


/* ----------------------------------------------------------------------------
   4. THE QUERIES FOR THE REPORT

   Each one answers a question a manager would ask. Screenshot the result grid for
   the report, and run the last one first if you only want to prove the layer
   works.
   ---------------------------------------------------------------------------- */

-- Q1. How is revenue moving month by month, and is it growing?
SELECT * FROM dbo.vw_monthly_revenue ORDER BY year_number, month_number;
GO

-- Q2. Which ten products bring in the most money?
SELECT TOP (10) product_name, category, units_sold, revenue, pct_of_total_revenue, revenue_rank
FROM dbo.vw_product_performance
ORDER BY revenue DESC;
GO

-- Q3. Which category earns the most?
SELECT * FROM dbo.vw_category_performance ORDER BY revenue DESC;
GO

-- Q4. Which market performs best, and what does the average basket look like?
SELECT * FROM dbo.vw_store_performance ORDER BY revenue DESC;
GO

-- Q5. Are customers coming back, or is every sale a new customer?
SELECT * FROM dbo.vw_customer_repeat_rate ORDER BY invoice_bucket;
GO

-- Q6. Do people spend more at the weekend?
SELECT * FROM dbo.vw_weekday_split;
GO

-- Q7. When in the day does the shop sell?
SELECT * FROM dbo.vw_order_hour ORDER BY invoice_hour;
GO

-- Q8. Cross-check: does SQL agree with the notebook's reconciliation cell?
--     sale_lines must equal the fact row count the notebook printed (1,003,357)
--     and total_revenue must equal the notebook's "total revenue matches" figure
--     (19643861.62). If it does not, something between the notebook and SQL is
--     wrong and the report should say so rather than hide it.
SELECT
    COUNT_BIG(*)                             AS sale_lines,
    COUNT(DISTINCT invoice_id)               AS invoices,
    COUNT(DISTINCT customer_key)             AS customers,
    SUM(quantity)                            AS units_sold,
    CAST(SUM(line_amount) AS DECIMAL(18, 2)) AS total_revenue
FROM dbo.fact_sales;
GO

-- Q9. THE PROOF. Row count for every table, then one real join between the fact
--     table and a dimension. If both halves of this run, the SQL layer is working:
--     the files are reachable, the column names match, and the star schema joins.
SELECT 'dim_date' AS table_name, COUNT_BIG(*) AS row_count FROM dbo.dim_date
UNION ALL SELECT 'dim_product',  COUNT_BIG(*) FROM dbo.dim_product
UNION ALL SELECT 'dim_customer', COUNT_BIG(*) FROM dbo.dim_customer
UNION ALL SELECT 'dim_store',    COUNT_BIG(*) FROM dbo.dim_store
UNION ALL SELECT 'fact_sales',   COUNT_BIG(*) FROM dbo.fact_sales;
GO

-- Fact joined to two dimensions: revenue per month per category, top 15.
SELECT TOP (15)
    d.year_number,
    d.month_number,
    p.category,
    COUNT_BIG(*)                               AS sale_lines,
    SUM(f.quantity)                            AS units_sold,
    CAST(SUM(f.line_amount) AS DECIMAL(18, 2)) AS revenue
FROM dbo.fact_sales  AS f
JOIN dbo.dim_date    AS d ON d.date_key    = f.date_key
JOIN dbo.dim_product AS p ON p.product_key = f.product_key
GROUP BY d.year_number, d.month_number, p.category
ORDER BY revenue DESC;
GO


/* ----------------------------------------------------------------------------
   FALLBACK: if CREATE EXTERNAL TABLE fails

   External tables need the folder to exist and your identity to be allowed to
   read it. If you are stuck on them, OPENROWSET reads the same files with no
   external table at all, so you can keep working and fix the tables later. Note
   the HTTPS endpoint and the absence of any credential: same passthrough, same
   role requirement.

   CREATE OR ALTER VIEW dbo.vw_sales_raw
   AS
   SELECT *
   FROM OPENROWSET(
           BULK 'https://sa1retail.dfs.core.windows.net/curated/retail/fact_sales/2009/12/01/part-00000.parquet',
           FORMAT = 'PARQUET'
        ) AS rows;

   CREATE OR ALTER VIEW dbo.vw_product_raw
   AS
   SELECT *
   FROM OPENROWSET(
           BULK 'https://sa1retail.dfs.core.windows.net/curated/retail/dim_product/part-00000.parquet',
           FORMAT = 'PARQUET'
        ) AS rows;
   ---------------------------------------------------------------------------- */
