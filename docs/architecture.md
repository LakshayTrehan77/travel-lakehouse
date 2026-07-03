# Architecture

## Medallion Overview

```mermaid
flowchart LR
    subgraph Sources
<<<<<<< HEAD
        A1[REST Countries API]
        A2[Open-Meteo API]
        A3[ExchangeRate open.er-api.com]
        A4[World Bank API]
=======
        A1[World Bank Country API]
        A2[Open-Meteo Historical Weather Archive]
        A3[Frankfurter Exchange Rate API]
        A4[World Bank Indicator API]
>>>>>>> 7956b4c (config changes)
    end

    subgraph Volume["Unity Catalog Volume: raw_data"]
        V1[countries/*.json]
        V2[weather/*.json]
        V3[exchange_rates/*.json]
        V4[world_bank/*.json]
    end

    subgraph Bronze
        B1[bronze_countries]
        B2[bronze_weather]
        B3[bronze_exchange_rates]
        B4[bronze_world_bank]
    end

    subgraph Silver
        S1[dim_country - SCD1]
        S2[dim_exchange_rate - SCD2]
        S3[silver_weather / silver_weather_latest]
        S4[silver_world_bank / silver_world_bank_latest]
    end

    subgraph Gold
        G1[dim_country_gold]
        G2[dim_currency_gold]
        G3[dim_date_gold]
        G4[fact_country_weather]
        G5[fact_tourism_arrivals]
        G6[fact_country_economics]
        G7[kpi_* materialized views]
    end

    A1 --> V1 --> B1 --> S1 --> G1
    A2 --> V2 --> B2 --> S3 --> G4
    A3 --> V3 --> B3 --> S2 --> G2
    A4 --> V4 --> B4 --> S4 --> G5
    G1 --> G4
    G1 --> G5
    G1 --> G6
    G2 --> G6
    G4 --> G7
    G5 --> G7
    G6 --> G7
```

## Component Responsibilities

| Layer | Responsibility | Technology |
|---|---|---|
<<<<<<< HEAD
| Ingestion | Pull data from APIs, write raw JSON to Volumes | Python jobs in `bronze/` |
=======
| Ingestion | Pull data from APIs incrementally (date-range backfill), write raw JSON to Volumes | Python jobs in `bronze/`, driven by `configs/incremental_config.yaml` |
>>>>>>> 7956b4c (config changes)
| Bronze | Land raw JSON as Delta with audit columns | Declarative Pipeline `pipelines/bronze_pipeline.py` |
| Silver | Clean, standardize, dedupe, SCD1/SCD2, DQ checks | Declarative Pipeline `pipelines/silver_pipeline.py` |
| Gold | Star schema facts, dimensions, KPIs | Declarative Pipeline `pipelines/gold_pipeline.py` |
| Maintenance | OPTIMIZE, ZORDER, VACUUM | `jobs/optimize.py` |
| Validation | Row counts, referential integrity, SCD2 checks | `jobs/validate.py` |

<<<<<<< HEAD
=======
## Why These Four APIs

All four sources are free, require no API key, and — critically — support genuine historical/backfill queries rather than only "latest" snapshots:

- **World Bank Country API** — stable government open-data infrastructure, no key, provides `capitalCity`/`latitude`/`longitude` used to drive the weather lookup and `region`/`incomeLevel` used for grouping in gold.
- **Open-Meteo Historical Weather Archive** — ERA5 reanalysis back to 1940, queried with `start_date`/`end_date`, no key. Used instead of a "current conditions" endpoint specifically so the pipeline can demonstrate real incremental date-range backfilling.
- **Frankfurter** — ECB reference exchange rates back to 1999-01-04, queried with a `{start}..{end}` date range, no key. Feeds the SCD2 dimension with one row per currency per rate-change date.
- **World Bank Indicator API** — the same API family as the country dimension, queried by `date={start_year}:{end_year}`, no key.

Currency codes are joined from a small static ISO 4217 reference table (`common/reference_data.py`) rather than a fifth API call, since country-to-currency mappings are effectively static reference data.

>>>>>>> 7956b4c (config changes)
## Why Serverless + Unity Catalog

Databricks Free Edition provisions a serverless SQL/compute environment with a workspace catalog already attached to Unity Catalog. All tables, volumes and pipelines in this project use three-level names (`catalog.schema.table`) so no manual cluster configuration is required.
