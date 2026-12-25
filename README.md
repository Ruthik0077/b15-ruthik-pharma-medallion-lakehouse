# b15-ruthik-pharma-medallion-lakehouse

BioVanguard Pharma Commercial Rx & HCP Lakehouse — an end-to-end medallion
architecture (Bronze → Silver → Gold) built on Databricks with Unity Catalog,
Delta Lake, and PySpark.

## Overview

The project ingests raw pharma commercial extracts — HCP (healthcare
professional) master, drug catalog, and Rx (prescription) transactions — from
`/Volumes/biovanguard_pharma/source_data/raw/b15_pharma_medallion_source_files_v2`,
and progressively refines them into governed Delta tables and an analytics-ready
dimensional model in the `biovanguard_pharma` catalog.

## Repository structure

```
b15-ruthik-pharma-medallion-lakehouse/
├── README.md
└── Medallion Pipeline Notebooks/
    ├── 01_bronze_ingestion    # raw, append-only ingestion
    ├── 02_silver_cleansing    # incremental cleansing + quarantine
    └── 03_gold_modeling      # dimensional model (SCD2, facts, views)
```

## Architecture

### Bronze (raw, append-only)

Notebook: `01_bronze_ingestion`

* Loads the CSV extracts into `biovanguard_pharma.bronze` as **managed Delta
  tables** (`brz_hcp_master`, `brz_drug_catalog`, `brz_rx_transactions`).
* Every source column is preserved as `STRING`; rows are stamped with
  `_source_file` and `_ingestion_ts` for lineage.
* Duplicate ingestion is blocked: any `_source_file` already present in the
  target is skipped (left-anti join), so re-running a load is idempotent.
* Day 1 (initial) and Day 2 (incremental) extracts are loaded separately via
  the `LOAD_DAY` configuration (`day1` / `day2`).

### Silver (cleansed, conformed)

Notebook: `02_silver_cleansing`

* `slv_hcp_master` — dedupe by `hcp_id` (latest modified wins), whitespace/
  case standards, email validation with remediation, multi-format date parsing.
* `slv_drug_catalog` — dedupe by `drug_id`, typed DECIMAL price/rebate, launch
  date/year.
* `slv_rx_transactions` — dedupe by `rx_id` (latest timestamp wins),
  currency-stripped discounts, typed quantities; negative or malformed records
  are quarantined into `slv_rx_quarantine`.
* Processing is **incremental and watermark-driven**: watermarks live in
  `biovanguard_pharma.gold.etl_control_table` and advance only after successful
  MERGEs, so failures never lose data.

### Gold (dimensional model)

Notebook: `03_gold_modeling`

* `gld_dim_hcp` — **SCD Type 2** HCP dimension (surrogate key `hcp_sk`,
  `effective_from` / `effective_to` / `is_current`, attribute change hash);
  orphan HCPs map to a seeded UNKNOWN member.
* `gld_dim_drug` — Type 1 drug dimension (WAC price, rebate %, launch year).
* `gld_fact_rx_sales` — one row per `rx_id` with point-in-time HCP
  attribution and exact revenue formulas:
  * `gross_sales_amt = trx_qty * unit_wac_price`
  * `expected_rebate_amt = gross_sales_amt * rebate_pct / 100`
  * `net_sales_amt = gross_sales_amt - discount_amt`
* `vw_commercial_rx_analytics` — conformed analytics view joining the fact
  table with both dimensions.

## How to run

Run the notebooks in order, top to bottom, on an attached cluster:

1. `01_bronze_ingestion` — set `LOAD_DAY = "day1"` for the initial load, then
   `"day2"` for the incremental extracts; each run is idempotent.
2. `02_silver_cleansing` — creates/advances the ETL control table watermarks
   and MERGEs cleansed records into silver.
3. `03_gold_modeling` — rebuilds/updates the gold dimensions, fact, and
   analytics view.

Every notebook ends with validation cells (row counts, uniqueness checks,
quarantine/orphan reporting, watermark progression) — check they all `PASS`
after a run.