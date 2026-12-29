# Azure Lakehouse

[![ci](https://github.com/ramaniyash967-dot/azure-lakehouse-/actions/workflows/ci.yml/badge.svg)](https://github.com/ramaniyash967-dot/azure-lakehouse-/actions/workflows/ci.yml)

A batch data pipeline that takes raw e-commerce orders and turns them into clean, query-ready tables, built with Azure Databricks, PySpark and Delta Lake.

The data is the [Brazilian E-Commerce dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce): customers, orders, items, payments, reviews, products and sellers. It moves through Bronze, Silver and Gold layers, and the finished tables land in Azure SQL, where a BI tool can pick them up.

I wanted this project to handle the things that go wrong in real pipelines: a job that runs twice, orders that change after they were loaded, and bad rows that shouldn't reach a report.

## How it works

```mermaid
flowchart LR
    CSV[Olist CSV files] -->|load_source.py| SRC[(Azure SQL<br/>src schema)]
    SRC -->|copy as Parquet| LAND

    subgraph LAKE[Azure Data Lake Gen2]
        LAND[Landing] --> BRONZE[Bronze<br/>raw history]
        BRONZE --> CHECK{Quality<br/>checks}
        CHECK -->|good rows| SILVER[Silver<br/>clean, merged]
        CHECK -->|bad rows| QUAR[Quarantine]
        SILVER --> GOLD[Gold<br/>star schema]
    end

    GOLD -->|JDBC| DW[(Azure SQL<br/>dw schema)]
```

| Layer | What happens there |
| --- | --- |
| **Landing** | Parquet files, one folder per table and run date |
| **Bronze** | The same data as Delta tables, partitioned by run date and stamped with an ingestion time |
| **Silver** | Text trimmed, duplicates removed, rules checked, then merged on each table's business key |
| **Quarantine** | Rows that broke a rule, kept so you can see what was wrong with them |
| **Gold** | Dimensions, a fact table and a daily sales summary |

There's also an [interactive version of the architecture on GitDiagram](https://gitdiagram.com/ramaniyash967-dot/azure-lakehouse-).

## Design choices

**Running a date twice is safe.** Bronze replaces only the partition for that run date, and Silver uses a Delta `MERGE`. A rerun doesn't create duplicates.

**Changed orders get updated.** If an order arrives as `delivered` and later comes back as `canceled`, Silver updates the existing row. The source loader cancels 50 delivered orders from batch 2 onwards so there's something real to test this with.

**Bad data has a limit.** Every table has its own rules, such as "price can't be negative" or "review score must be 1 to 5". Rows that fail go to quarantine. If more than 5% of a table fails, the run stops before that table is merged into Silver. The counts for each run are saved to `gold/ops/dq_results`.

**The same code runs locally and in Azure.** With `LAKE_ACCOUNT` set, paths point to the data lake. Without it, they point to a local folder, so the tests don't need a cloud account.

## Gold tables

| Table | One row per |
| --- | --- |
| `fact_order_items` | Item in an order, with price, freight, review score, delivery days and a late flag |
| `dim_customer` | Customer ID, with city and state |
| `dim_product` | Product, with its category in English where a translation exists |
| `dim_seller` | Seller, with city and state |
| `dim_date` | Day, from 2016 to 2018 |
| `agg_daily_sales` | Day, with orders, revenue and average delivery time (canceled orders left out) |

Once they're in Azure SQL, a question like "which categories arrive late most often?" is one short query:

```sql
SELECT p.category,
       COUNT(*) AS items,
       AVG(CASE WHEN f.is_late = 1 THEN 100.0 ELSE 0 END) AS late_pct
FROM dw.fact_order_items f
JOIN dw.dim_product p ON p.product_id = f.product_id
WHERE f.delivery_days IS NOT NULL
GROUP BY p.category
ORDER BY late_pct DESC;
```

## Project structure

```text
├── notebooks/
│   ├── run_batch.py          # Runs the pipeline for one date
│   └── maintenance.py        # OPTIMIZE and VACUUM for Silver and Gold
├── scripts/
│   ├── provision.sh          # Creates the Azure resources
│   ├── bootstrap_secrets.sh  # Copies credentials into a Databricks secret scope
│   └── load_source.py        # Loads the Olist CSVs into Azure SQL
├── src/
│   ├── common/               # Paths, secrets and Spark setup
│   └── lakehouse/            # Bronze, Silver, quality, Gold and SQL load
├── tests/                    # pytest suite on local Spark
└── .github/workflows/ci.yml  # Lint and tests on every push and pull request
```

## Run the tests locally

You need Python 3.11 and Java 17.

```bash
git clone https://github.com/ramaniyash967-dot/azure-lakehouse-.git
cd azure-lakehouse-
python -m venv .venv
source .venv/bin/activate      # Windows Git Bash: source .venv/Scripts/activate
pip install -r requirements-dev.txt

ruff check .
pytest -q
```

The tests cover merging and updates, text cleaning, the quality rules and the 5% limit, reruns, and the size of the fact table.

## Run it on Azure

You need an Azure subscription, the Azure CLI, the Databricks CLI and ODBC Driver 18 for SQL Server. **These resources cost money while they exist**, so see [Clean up](#clean-up) when you're finished.

**1. Create the resources**

```bash
az login
bash scripts/provision.sh
source .env
```

This sets up the data lake, Azure SQL, Key Vault, Data Factory, a Databricks workspace and a service principal. The settings, including passwords, are written to `.env`. Git ignores that file, so keep it that way.

**2. Store the credentials in Databricks**

```bash
databricks auth login --host "$DBX_URL"
bash scripts/bootstrap_secrets.sh
```

**3. Load the source data**

Download the dataset from Kaggle, unzip it into `data/raw/olist/`, then run:

```bash
python scripts/load_source.py --batch 1
```

There are three batches. Each contains all orders up to a later date, so you can watch the data grow and change:

| Batch | Orders up to |
| --- | --- |
| 1 | 30 June 2017 |
| 2 | 31 December 2017 |
| 3 | 31 December 2018 |

**4. Copy the source tables to landing**

Copy each table in the `src` schema to the `landing` container as Parquet, using this layout:

```text
olist/<table>/run_date=<YYYY-MM-DD>/
```

`provision.sh` creates a Data Factory for this step, but the copy pipeline itself isn't in the repo yet, so you'll need to build it there.

**5. Run the pipeline**

Add this repo to your Databricks workspace as a Git folder, open `notebooks/run_batch.py`, attach a cluster and fill in the widgets:

| Widget | Value |
| --- | --- |
| `run_date` | The date used in landing, for example `2026-11-02` |
| `lake_account` | `LAKE_ACCOUNT` from your `.env` |
| `skip_sql` | `true` to stop at Gold, `false` to also load Azure SQL |

Repeat steps 3 to 5 with the next batch and a new `run_date` to see updates flow through. Run `notebooks/maintenance.py` now and then to compact small files and remove ones older than seven days that are no longer used.

### Clean up

This permanently deletes everything `provision.sh` created:

```bash
az group delete -n "$RG"
az ad sp delete --id "$SP_ID"
```

## What's next

- Add the Data Factory copy pipeline to the repo
- Schedule the batch instead of starting it by hand
- Bring payments into Gold (they currently stop at Silver)

## Credits

Data from [Olist on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Check the dataset page for its license terms before reusing it.
