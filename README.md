# 🚕 Transportation Medallion Pipeline

> An end-to-end Databricks lakehouse project that streams raw intercity cab trips (GoodCabs) through a Bronze → Silver → Gold medallion architecture, enforces data quality, upserts changes with Auto CDC, and serves city-level analytics through an AI/BI dashboard.

[![Lint](https://github.com/RajayJain/Transportation-Medallion-Pipeline/actions/workflows/lint.yml/badge.svg)](https://github.com/RajayJain/Transportation-Medallion-Pipeline/actions/workflows/lint.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks&logoColor=white)](https://databricks.com)
[![Spark Declarative Pipelines](https://img.shields.io/badge/Spark-Declarative%20Pipelines-E25A1C?logo=apachespark&logoColor=white)](https://docs.databricks.com/aws/en/spark/)
[![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8)](https://delta.io/)
[![Unity Catalog](https://img.shields.io/badge/Governance-Unity%20Catalog-1B3139)](https://www.databricks.com/product/unity-catalog)
[![Cities](https://img.shields.io/badge/Cities-10-0284c7)](#-gold--business-ready-facts)
[![Last Commit](https://img.shields.io/github/last-commit/RajayJain/Transportation-Medallion-Pipeline)](https://github.com/RajayJain/Transportation-Medallion-Pipeline/commits/main)

## 📌 Project overview

Cab operators generate trip data continuously, and raw files arrive with late updates, bad ratings, and no business context. Analysts need a trusted, deduplicated, city-aware dataset instead.

This project builds a reproducible lakehouse workflow that:

- 📥 ingests trip files incrementally with Auto Loader, so history is never reprocessed;
- 🧹 validates records with data-quality expectations before they reach analysts;
- 🔁 upserts trip changes with Auto CDC (SCD Type 1), keyed on trip id;
- 🗓️ generates a calendar dimension with weekday/weekend flags and Indian national holidays;
- 🏙️ publishes a conformed `fact_trips` table plus one filtered view per city; and
- 📊 visualizes trip KPIs and trends in an AI/BI dashboard.

## 🏗️ Architecture

```mermaid
flowchart LR
    A[Raw CSVs in UC Volume] --> B[Bronze raw ingestion]
    B --> C[Silver clean and validate Auto CDC]
    C --> D[Gold fact_trips and per-city views]
    D --> E[AI/BI dashboard]
    J[Lakeflow Job continuous] --> P[Spark Declarative Pipeline]
    P --> B
```

## ✨ Dashboard preview

![Transportation Dash — AI/BI dashboard with trip KPIs, pickup trends, and hourly/daily breakdowns](dashboard/Transportation_Dash.png)

📄 Also available as a one-page PDF: [Transportation_Dash.pdf](dashboard/Transportation_Dash.pdf)

## 🗂️ Repository structure

| Folder | Contents |
| --- | --- |
| `bronze/` | Raw ingestion — Auto Loader (streaming) + batch CSV |
| `silver/` | Cleaning, data-quality expectations, Auto CDC (SCD Type 1) |
| `gold/` | `fact_trips` view + 10 per-city views |
| `dashboard/` | AI/BI dashboard definition (`Transportation_Dash.lvdash.json`) + PNG and PDF snapshots |
| `pipeline/` | Spark Declarative Pipeline settings (JSON) |
| `job/` | Lakeflow Job definition (JSON) |
| `setup/` | Catalog & schema bootstrap notebook |

## 🧭 Data flow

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

`Transportation_Dash.lvdash.json` — AI/BI dashboard with **Total Trips** and **Avg Fare per Trip** KPIs, **Pickups Over Time** and **Weekly Pickups Trend** lines, plus **Pickups by Hour of Day**, **Pickups by Day of Week**, and **Avg Trip Distance by Pickup ZIP**. It currently runs over the Databricks sample dataset `samples.nyctaxi.trips` (see [Limitations](#-limitations)).

### 🧱 Setup — `setup/`

`project_setup.py` (Databricks notebook source format) creates the `transportation` catalog and its `bronze`, `silver`, and `gold` schemas.

## 🧩 Key design decisions

| Decision | Choice | Trade-off |
| --- | --- | --- |
| Ingestion | Auto Loader with schema inference and rescue mode | New files are picked up incrementally and unexpected columns are captured, not lost; inferred schemas should be pinned before production use |
| Change handling | Auto CDC, SCD Type 1, keyed on trip id | One current row per trip and safe reruns; earlier versions of a changed trip are not kept in Silver (Bronze Change Data Feed remains available for audit) |
| Reference data | Batch materialized city and calendar dimensions | Small, rarely changing tables are cheap to rebuild on every run |
| Calendar | Generated from `start_date` / `end_date` parameters | No external source to maintain; the window must cover the trip dates |
| City access | One filtered view per city | Simple to query and grant per city; ten near-identical views are more to maintain than one row-filtered object |
| Compute | Serverless with Photon | No cluster tuning; cost scales with pipeline activity |

## ✅ Data quality & validation

| Layer | Control | Why it matters |
| --- | --- | --- |
| Bronze | Rescue mode on schema drift (trips) | Unexpected columns are kept, not silently dropped |
| Bronze | Corrupt-record capture (city) | Malformed rows can be inspected instead of failing the load |
| Bronze | Deterministic per-file ingest timestamps | Gives stable lineage and repeatable results |
| Silver | Business date year ≥ 2020 | Blocks implausible or default dates |
| Silver | Passenger and driver ratings between 1 and 10 | Keeps rating metrics valid |
| Silver | Auto CDC keyed on trip id | Reruns and late updates do not create duplicate trips |
| Silver | Parameterized calendar dimension | Date logic is consistent across every downstream query |

Before a production refresh, consider adding checks for null trip and city ids, negative or zero fares and distances, orphaned city ids, and unexpected city labels, plus an explicit rule for what happens to rows that fail an expectation (drop, fail the update, or quarantine).

## 🚀 Getting started

### Prerequisites

- A Databricks workspace with Unity Catalog and serverless Spark Declarative Pipelines enabled
- The GoodCabs `trips` and `city` CSV files

### 1. Bootstrap the catalog

Import `setup/project_setup.py` into your workspace as a notebook and run it to create the `transportation` catalog and the `bronze`, `silver`, and `gold` schemas.

### 2. Create the volume and load the data

Create the landing volume if it does not exist:

```sql
CREATE SCHEMA IF NOT EXISTS transportation.goodcabs;
CREATE VOLUME IF NOT EXISTS transportation.goodcabs.data_store;
```

Upload the trips CSVs to `/Volumes/transportation/goodcabs/data_store/trips` and the city CSV to the path set at the top of `bronze_city.py`.

### 3. Create and run the pipeline

Create a Spark Declarative Pipeline from the `bronze/`, `silver/`, and `gold/` folders using `pipeline/Transportation_Medallion_pipeline.json` (adjust the library glob path to your workspace location), then run it.

### 4. Optional: schedule it

Create the Lakeflow Job from `job/Transportation_Medallion_job.json`, replacing `<YOUR_PIPELINE_ID>` with your pipeline id. The job is continuous and ships paused.

### 5. Restore the dashboard

Import `dashboard/Transportation_Dash.lvdash.json` (Dashboards → Import).

## 🔍 Findings & recommendations

- 📊 **Point the dashboard at the Gold layer first.** The pipeline already produces `fact_trips` with city and calendar context, so repointing the dashboard to it is the highest-impact next step. It would put city comparisons, weekday vs. weekend demand, and holiday effects on screen, which the sample dataset cannot show.
- 🧹 **Decide what a failed expectation should do.** Rating and date checks protect Silver, but each should have a documented outcome: drop and count, fail the update, or route to a quarantine table. A quarantine table keeps rejected trips visible for investigation.
- 🧮 **Add aggregated Gold tables.** `fact_trips` serves detail-level analysis. Pre-aggregated tables such as trips and revenue by city and month, or average ratings by city, make dashboards faster and keep metric definitions in one place.
- 🔐 **Consider consolidating the city views.** If the ten views exist to scope access by city, a single view with a row filter or dynamic view in Unity Catalog does the same job with one object to maintain, combined with per-city grants.
- 🗓️ **Keep the calendar window aligned with the data.** The pipeline parameters default to calendar year 2025. Confirm trip dates fall inside the window, or widen it, so no trips lose their calendar attributes in the join.
- 🕰️ **Revisit SCD Type 1 if auditability matters.** It is the right fit while only the latest state of a trip matters. If trip corrections must be traceable, use Bronze Change Data Feed or move the trips table to SCD Type 2.

## 🧱 Limitations

- The dashboard currently reads the `samples.nyctaxi.trips` sample dataset, not the GoodCabs Gold tables, so its charts do not reflect this pipeline's output.
- The Lakeflow Job is paused by default and needs a pipeline id before it will run.
- The calendar window is set to 2025 in the pipeline configuration.
- Expectation failure handling and data-quality metrics are not yet surfaced in a dashboard or alert.
- No automated tests cover the transformation logic; only the lint workflow runs in CI.
- The `goodcabs` volume and the raw CSV files are not included in the repository and must be supplied separately.

## 🔮 Future scope

- **Dashboard on Gold:** rebuild the AI/BI dashboard over `fact_trips` with city, fare, rating, and holiday dimensions.
- **Aggregated marts:** add Gold tables for monthly city performance, repeat-passenger rate, and driver and passenger rating trends.
- **Quarantine and observability:** route failed records to a quarantine table and chart expectation pass/fail counts from the pipeline event log.
- **Testing and CI:** add unit tests for the transformation logic and run them alongside the lint workflow on every pull request.
- **Governance:** replace the per-city views with row-level security and Unity Catalog grants for city managers.
- **Environments:** parameterize catalog and path names for dev, staging, and prod, and deploy with Databricks Asset Bundles.
- **History tracking:** evaluate SCD Type 2 for trips and dimensions if auditability becomes a requirement.
- **Advanced analytics:** build demand forecasting, peak-hour pricing analysis, and driver utilization models on the Gold layer.
- **Alerting:** add freshness and volume alerts so a stalled ingestion is noticed quickly.

## 🏁 Conclusion

This project is a working foundation for a production-style lakehouse: files are ingested incrementally, validated, deduplicated with Auto CDC, enriched with city and calendar context, and exposed as business-ready Gold views. The remaining work is mostly about proving the value of the data: pointing the dashboard at the Gold layer, adding aggregated marts, and documenting what happens to bad records. Those steps turn a clean pipeline into decisions about which cities, days, and hours drive the business.

---

# 🤝 Connect With Me

## 👤 Author

**Rajay Jain**

* **📧 Email**: jainrajay2001@gmail.com
* **💼 LinkedIn**: [www.linkedin.com/in/rajay-ajay-jain-a3abb4168](https://www.linkedin.com/in/rajay-ajay-jain-a3abb4168)
* **🐙 GitHub**: [https://github.com/RajayJain](https://github.com/RajayJain)

### ⭐ If this project helped you, drop a star — it means a lot!

<img src="https://capsule-render.vercel.app/api?type=waving&color=gradient&customColorList=6,11,20&height=120&section=footer&text=Thanks%20for%20visiting!&fontSize=28&fontColor=ffffff" />
