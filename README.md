# Azure Sales Analytics Pipeline

*An end-to-end Azure data engineering pipeline built on the Medallion Architecture — from raw CSVs to analytics-ready Gold layer views.*

![Azure Data Factory](https://img.shields.io/badge/Azure-Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-PySpark-FF3621?logo=databricks&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS-Gen2-0078D4?logo=microsoftazure&logoColor=white)
![Azure Synapse Analytics](https://img.shields.io/badge/Azure-Synapse%20Analytics-0078D4?logo=microsoftazure&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-8A2BE2)

## Overview

This project implements a production-style, end-to-end data pipeline on Azure using the **Medallion (Bronze → Silver → Gold) Architecture**. The open-source *Adventure Works* retail sales dataset is ingested from a GitHub-hosted source into Azure Data Lake Storage Gen2 using a **metadata-driven, parameterized Azure Data Factory pipeline**, cleaned and transformed with **PySpark on Azure Databricks**, and served to analytics tools through **Azure Synapse Analytics** serverless SQL views — with no data ever copied into a separate warehouse.

## Architecture

```mermaid
flowchart LR
    A[("GitHub<br/>data/*.csv")] -->|HTTP Linked Service| B["Azure Data Factory<br/>Parameterized Pipeline"]
    B -->|Copy Activity| C[("ADLS Gen2<br/>🥉 Bronze")]
    C -->|Read raw CSVs| D["Azure Databricks<br/>PySpark"]
    D -->|Write Parquet| E[("ADLS Gen2<br/>🥈 Silver")]
    E -->|OPENROWSET + Views| F["Azure Synapse Analytics<br/>🥇 Gold"]
    F --> G["Power BI"]
```

Synapse queries the Silver Parquet files directly from the lake via `OPENROWSET()` — a **lakehouse** pattern with no dedicated SQL warehouse to keep in sync.

## Dataset

The `data/` folder holds the source files: the open-source **[Adventure Works](https://www.kaggle.com/datasets/atulmittal199174/adventure-works-dataset)** dataset — a simulated bicycle & accessories retailer — which also doubles as the HTTP source the ADF pipeline pulls from.

| File | Contents |
|---|---|
| `AdventureWorks_Calendar.csv` | Date dimension |
| `AdventureWorks_Customers.csv` | Customer demographics & profile |
| `AdventureWorks_Product_Categories.csv` | Top-level product categories |
| `AdventureWorks_Product_Subcategories.csv` | Product subcategories |
| `AdventureWorks_Products.csv` | Product master data (SKU, cost, price) |
| `AdventureWorks_Returns.csv` | Product return transactions |
| `AdventureWorks_Sales_2015/2016/2017.csv` | Sales order transactions (one file per year) |
| `AdventureWorks_Territories.csv` | Sales territory / region reference |

## Pipeline Stages

### 🥉 Bronze — Ingestion (Azure Data Factory)

- An **HTTP Linked Service** reads the raw CSVs directly from this repo's `data/` folder on GitHub; an **ADLS Gen2 Linked Service** handles the sink
- Started as a static single-file Copy Activity, then rebuilt as a **metadata-driven, parameterized pipeline**:
  - `git.json` (uploaded to a `parameters/` path in the lake) lists each file's relative URL, sink folder, and sink filename
  - A **Lookup Activity** reads that config
  - A **ForEach Activity** iterates over every entry and drives a parameterized **Copy Activity**, loading all 10 files in a single pipeline run instead of one pipeline per file
- Result: every raw file lands in its own subfolder under the `bronze` container

### 🥈 Silver — Transformation (Azure Databricks / PySpark)

Databricks authenticates to ADLS Gen2 via **OAuth using a Microsoft Entra ID App Registration** (client ID/secret/tenant, granted `Storage Blob Data Contributor`) — no storage account keys involved.

- **`notebooks/Bronze-Notebook`** — sets up the ADLS OAuth connection and reads/validates the raw Bronze files before transformation
- **`notebooks/Silver-Notebook`** — applies the transformation logic per dataset:
  - **Calendar** — derives `Month` and `Year` from `Date` via `withColumn`
  - **Customers** — builds `FullName` from `Prefix`/`FirstName`/`LastName` using `concat()` + `lit()`, then drops the now-redundant source columns
  - **Products** — extracts `ProductSize` from `ProductSKU` via `split()`, backfilling sizeless SKUs with `fillna({'ProductSize': 'Not Applicable'})`
  - **Sales** — casts `OrderDate` to timestamp, normalizes `OrderNumber` (`SO` → `ON`) with `regexp_replace`, and derives `OrderLineColumn` (`OrderLineItem × OrderQuantity`)
  - `groupBy`/`agg` aggregations power in-notebook visualizations: sales by territory, sales trend by month/year, and stock intake by month/year
- Transformed output is written as **Parquet** (append mode) to the `silver` container

### 🥇 Gold — Serving (Azure Synapse Analytics)

- A **Managed Identity** on the Synapse workspace is granted `Storage Blob Data Contributor` on the storage account — again, no keys or secrets
- The serverless SQL pool queries the Silver Parquet files directly with `OPENROWSET()`, with zero data duplication
- A dedicated `gold` schema holds SQL **views** (`gold.calendar`, `gold.customers`, etc.) so analysts can query the lake like a regular SQL database
- These views are the direct source for Power BI reporting

## Repository Structure

```
azure-retail-analytics-pipeline/
├── data/                          # Source CSVs (Adventure Works) — also the ADF HTTP source
│   ├── AdventureWorks_Calendar.csv
│   ├── AdventureWorks_Customers.csv
│   ├── AdventureWorks_Product_Categories.csv
│   ├── AdventureWorks_Product_Subcategories.csv
│   ├── AdventureWorks_Products.csv
│   ├── AdventureWorks_Returns.csv
│   ├── AdventureWorks_Sales_2015.csv
│   ├── AdventureWorks_Sales_2016.csv
│   ├── AdventureWorks_Sales_2017.csv
│   └── AdventureWorks_Territories.csv
├── notebooks/
│   ├── Bronze-Notebook            # ADLS OAuth setup + raw Bronze read/validation
│   └── Silver-Notebook            # PySpark transformations, Bronze → Silver (Parquet)
└── README.md
```

## Setup & Reproduction

**Prerequisites:** an Azure subscription, a storage account with **Hierarchical Namespace enabled** (ADLS Gen2, not Blob), Azure Data Factory, Azure Databricks, Azure Synapse Analytics, and a Microsoft Entra ID App Registration.

1. Create an ADLS Gen2 account with three containers: `bronze`, `silver`, `gold`
2. In ADF, create an **HTTP Linked Service** pointed at this repo's raw GitHub content, and an **ADLS Gen2 Linked Service** for the sink
3. Upload `git.json` to the lake, then build **Lookup → ForEach → parameterized Copy Activity** and run it to populate `bronze/`
4. Register an app in Entra ID, grant it `Storage Blob Data Contributor`, and use its credentials to configure OAuth in Databricks
5. Run `Bronze-Notebook` then `Silver-Notebook` to write cleaned Parquet to `silver/`
6. In Synapse, add a Managed Identity role assignment for ADLS, then run the Gold SQL script to create `OPENROWSET()`-backed views under a `gold` schema
7. Connect Power BI to the Synapse serverless SQL endpoint and build reports on the `gold` views

## Key Insights

- **Territory performance** — order volume grouped by `TerritoryKey` surfaces the strongest- and weakest-performing sales regions
- **Seasonality** — sales aggregated by year + month reveal consistent within-year growth patterns, useful for demand planning
- **Stock intake timing** — grouping by `StockDate` shows intake was front-loaded early in some years and back-loaded late in others, a useful signal for supply chain planning

## Skills Demonstrated

- Metadata-driven, parameterized ADF pipelines (Lookup + ForEach dynamic iteration)
- Key-less, identity-based security — Entra ID App Registration + Managed Identity, no storage keys in code
- PySpark transformations — `withColumn`, `concat`/`lit`, `split`, `fillna`, `regexp_replace`, `groupBy`/`agg`
- Medallion Architecture design and implementation end-to-end
- Lakehouse serving pattern via Synapse serverless SQL — analytics-ready views with zero data duplication


## Acknowledgements

Dataset: [Adventure Works, Kaggle](https://www.kaggle.com/datasets/atulmittal199174/adventure-works-dataset)

## Author

**Riju Dasgupta**
[LinkedIn](https://www.linkedin.com/in/riju-dasgupta/) · [GitHub](https://github.com/RijuDasgupta9116) 
