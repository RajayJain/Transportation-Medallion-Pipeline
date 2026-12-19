# 🚕 Transportation Medallion Pipeline

[![SQL Lint](https://github.com/RajayJain/Transportation-Medallion-Pipeline/actions/workflows/lint.yml/badge.svg)](https://github.com/RajayJain/Transportation-Medallion-Pipeline/actions/workflows/lint.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)](https://databricks.com)
[![Spark Declarative Pipelines](https://img.shields.io/badge/Spark-Declarative%20Pipelines-E25A1C?logo=apachespark&logoColor=white)](https://docs.databricks.com/aws/en/spark/)
[![Last Commit](https://img.shields.io/github/last-commit/RajayJain/Transportation-Medallion-Pipeline)](https://github.com/RajayJain/Transportation-Medallion-Pipeline/commits/main)
[![Repo Stars](https://img.shields.io/github/stars/RajayJain/Transportation-Medallion-Pipeline?style=social)](https://github.com/RajayJain/Transportation-Medallion-Pipeline/stargazers)

End-to-end transportation analytics on **Databricks**: raw intercity cab trip data (**GoodCabs**) is streamed through a **Bronze → Silver → Gold medallion architecture** with **Spark Declarative Pipelines**, orchestrated by a continuous **Lakeflow Job**, and visualized in an **AI/BI dashboard**.

## Architecture

```mermaid
flowchart LR
    A[Raw CSVs in UC Volume] --> B[Bronze raw ingestion]
    B --> C[Silver clean and validate Auto CDC]
    C --> D[Gold fact_trips and per-city views]
    D --> E[AI/BI dashboard]
    J[Lakeflow Job continuous] --> P[Spark Declarative Pipeline]
    P --> B
```

## Dashboard preview

![Transportation Dash — AI/BI dashboard with trip KPIs, pickup trends, and hourly/daily breakdowns](dashboard/Transportation_Dash.png)

📄 Also available as a one-page PDF: [Transportation_Dash.pdf](dashboard/Transportation_Dash.pdf)

## Repository structure

| Folder | Contents |
| --- | --- |
| `bronze/` | Raw ingestion — Auto Loader (streaming) + batch CSV |
| `silver/` | Cleaning, data-quality expectations, Auto CDC (SCD Type 1) |
| `gold/` | `fact_trips` view + 10 per-city views |
| `dashboard/` | AI/BI dashboard definition (`Transportation_Dash.lvdash.json`) + PNG and PDF snapshots |
| `pipeline/` | Spark Declarative Pipeline settings (JSON) |
| `job/` | Lakeflow Job definition (JSON) |
| `setup/` | Catalog & schema bootstrap notebook |

## Data flow

### 🥉 Bronze — raw ingestion

* `bronze_trips.py` — **Auto Loader** streaming ingestion of trips CSVs from `/Volumes/transportation/goodcabs/data_store/trips` (schema inference + rescue mode, 100 files per trigger, Change Data Feed and auto-optimization enabled).
* `bronze_city.py` — batch CSV load of the city reference data with corrupt-record capture and deterministic per-file ingest timestamps.

### 🥈 Silver — cleaning & validation

* `silver_trips.py` — staging view with **data-quality expectations** (business date year ≥ 2020, passenger/driver ratings 1–10) feeding an **Auto CDC flow** that upserts into `transportation.silver.trips` (SCD Type 1, keyed on trip id).
* `silver_city.py` — standardized city dimension.
* `silver_calendar.py` — generated calendar dimension (date keys, month/quarter/week attributes, weekday/weekend flags, Indian national holidays), driven by pipeline parameters `start_date` / `end_date`.

### 🥇 Gold — business-ready facts

* `gold_trips.sql` — `transportation.gold.fact_trips`: trips joined with the city and calendar dimensions.
* One filtered view per city:

| View | City | `city_id` |
| --- | --- | --- |
| `fact_trips_surat` | Surat | GJ01 |
| `fact_trips_vadodara` | Vadodara | GJ02 |
| `fact_trips_jaipur` | Jaipur | RJ01 |
| `fact_trips_chandigarh` | Chandigarh | CH01 |
| `fact_trips_lucknow` | Lucknow | UP01 |
| `fact_trips_coimbatore` | Coimbatore | TN01 |
| `fact_trips_visakhapatnam` | Visakhapatnam | AP01 |
| `fact_trips_mysore` | Mysore | KA01 |
| `fact_trips_indore` | Indore | MP01 |
| `fact_trips_kochi` | Kochi | KL01 |

### ⚙️ Orchestration — `pipeline/` and `job/`

* `pipeline/Transportation_Medallion_pipeline.json` — publishes to catalog `transportation`, schema `gold`; serverless compute with Photon; calendar window `2025-01-01 → 2025-12-31`; libraries loaded from the layer folders.
* `job/Transportation_Medallion_job.json` — continuous Lakeflow Job that triggers the pipeline (currently paused), retries the task on failure, and emails on failure. Replace `<YOUR_PIPELINE_ID>` with the id of the pipeline you create.

### 📊 Dashboard — `dashboard/`

`Transportation_Dash.lvdash.json` — AI/BI dashboard over a taxi trips dataset (`samples.nyctaxi.trips`): **Total Trips** and **Avg Fare per Trip** KPIs, **Pickups Over Time** and **Weekly Pickups Trend** lines, plus **Pickups by Hour of Day**, **Pickups by Day of Week**, and **Avg Trip Distance by Pickup ZIP**.

### 🧱 Setup — `setup/`

`project_setup.py` (Databricks notebook source format) creates the `transportation` catalog and its `bronze`, `silver`, and `gold` schemas.

## Tech stack

Databricks · Unity Catalog · Spark Declarative Pipelines · Auto Loader · Auto CDC · Delta Lake · PySpark · SQL · Lakeflow Jobs · AI/BI Dashboards

## Reproducing

1. Run `setup/project_setup.py` (import it into your workspace as a notebook) to create the catalog and schemas.
2. Place raw `city` and `trips` CSV files under `/Volumes/transportation/goodcabs/data_store/` (paths are set at the top of the bronze files).
3. Create a Spark Declarative Pipeline from the `bronze/`, `silver/`, and `gold/` folders using `pipeline/Transportation_Medallion_pipeline.json` (adjust the library glob path to your workspace location) and run it.
4. Optional: create the Lakeflow Job from `job/Transportation_Medallion_job.json` for continuous execution.
5. Import `dashboard/Transportation_Dash.lvdash.json` (Dashboards → import) to restore the dashboard.
