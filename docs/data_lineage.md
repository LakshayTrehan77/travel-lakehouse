# Data Lineage

## Business Keys That Join the Domain Together

| Key | Bronze Source | Used In |
|---|---|---|
<<<<<<< HEAD
| `cca3` / `country_code_iso3` | REST Countries | `dim_country`, all gold facts |
| `cca2` / `country_code` | REST Countries | joined against `bronze_weather.country_code` |
| `currency_code` | REST Countries (`currencies` map) + ExchangeRate API (`rates` map) | `dim_exchange_rate`, `fact_country_economics` |
| `countryiso3code` | World Bank | joined against `dim_country_gold.country_code_iso3` |
=======
| `id` (iso3) / `country_code_iso3` | World Bank Country API | `dim_country`, all gold facts |
| `iso2Code` / `country_code` | World Bank Country API | joined against `bronze_weather.country_code` |
| `currency_code` | Static reference (`common/reference_data.py`) + Frankfurter API rate keys | `dim_exchange_rate`, `fact_country_economics` |
| `countryiso3code` | World Bank Indicator API | joined against `dim_country_gold.country_code_iso3` |
| `observation_date` | Open-Meteo Historical Weather Archive (`daily.time`) | grain of `fact_country_weather` |
| `rate_date` | Frankfurter API (`rates` map keys) | sequencing column for the SCD2 `dim_exchange_rate` |
>>>>>>> 7956b4c (config changes)

## End-to-End Lineage Diagram

```mermaid
flowchart TD
<<<<<<< HEAD
    RC[REST Countries API] -->|cca3, cca2, currencies| BC[bronze_countries]
    BC --> STC[stg_countries temp view]
    STC -->|apply_changes SCD1| DC[dim_country]
    DC --> DCG[dim_country_gold]

    OM[Open-Meteo API] -->|country_code, city| BW[bronze_weather]
    BW --> SW[silver_weather]
    BW --> SWL[silver_weather_latest]
    SWL -->|join on country_code| FCW[fact_country_weather]
    DCG --> FCW

    ER[ExchangeRate API] -->|currency_code| BE[bronze_exchange_rates]
    BE --> STE[stg_exchange_rates temp view]
    STE -->|apply_changes SCD2| DE[dim_exchange_rate]
    DE --> DCUR[dim_currency_gold]
    DCUR -->|join on currency_code| FCE[fact_country_economics]
    DCG --> FCE

    WB[World Bank API] -->|countryiso3code| BWB[bronze_world_bank]
=======
    WBC[World Bank Country API] -->|id, iso2Code, capitalCity, lat/lon| BC[bronze_countries]
    BC --> STC[stg_countries temp view]
    REF[Static currency reference table] --> STC
    STC -->|apply_changes SCD1| DC[dim_country]
    DC --> DCG[dim_country_gold]

    OM[Open-Meteo Historical Weather Archive] -->|country_code, city, observation_date| BW[bronze_weather]
    BW --> SW[silver_weather]
    BW --> SWL[silver_weather_latest]
    SW -->|join on country_code| FCW[fact_country_weather]
    DCG --> FCW

    FX[Frankfurter API] -->|currency_code, rate_date| BE[bronze_exchange_rates]
    BE --> STE[stg_exchange_rates temp view]
    STE -->|apply_changes SCD2| DE[dim_exchange_rate]
    DE --> DCUR[dim_currency_gold]
    DCUR -->|join on currency_code, latest version| FCE[fact_country_economics]
    DCG --> FCE

    WB[World Bank Indicator API] -->|countryiso3code, date| BWB[bronze_world_bank]
>>>>>>> 7956b4c (config changes)
    BWB --> SWB[silver_world_bank]
    BWB --> SWBL[silver_world_bank_latest]
    SWB -->|join on country_iso3| FTA[fact_tourism_arrivals]
    DCG --> FTA

    FCW --> KPI1[kpi_climate_by_region]
    FTA --> KPI2[kpi_region_tourism_summary]
    FTA --> KPI3[kpi_top_tourism_destinations]
    FCE --> KPI4[kpi_currency_strength_ranking]
```

## Incremental Strategy Per Source

<<<<<<< HEAD
| Source | Strategy |
|---|---|
| Countries | Full snapshot re-fetched on demand; SCD1 merge keeps only current attributes |
| Weather | Skipped if already ingested for current UTC date; Autoloader tracks new files via checkpoint |
| Exchange Rates | Skipped if already ingested for current UTC date; SCD2 preserves rate history over time |
| World Bank | Rolling 5-year window re-fetched each run; deduplicated on `(country_iso3, indicator_code, obs_year)` |
=======
All incremental state lives in `configs/incremental_config.yaml` and is read/written through `common/incremental_utils.py`. See `README.md` Section 4 for the full field reference and a step-by-step guide to testing backfill behavior with `simulated_today_date`.

| Source | Strategy |
|---|---|
| Countries | Daily-snapshot reference dimension: `should_run_daily_source` skips re-fetching if `last_loaded.countries` already covers `get_run_date()`. Full snapshot re-fetched on each eligible run; SCD1 merge keeps only current attributes. |
| Weather | True date-range backfill: `get_next_load_start_date("weather", run_date)` computes the first un-loaded day (either `backfill_start_date` on first run, or `last_loaded.weather + 1 day`), and the Open-Meteo archive is queried for exactly `[start_date, run_date]` per country capital. |
| Exchange Rates | True date-range backfill via the same `get_next_load_start_date` pattern, calling Frankfurter's `{start}..{end}` time-series endpoint so every business day in the gap is captured as its own SCD2 version. |
| World Bank | Date-range backfill at year granularity: `date={start_year}:{end_year}` computed from the watermark, deduplicated on `(country_iso3, indicator_code, obs_year)`. |
>>>>>>> 7956b4c (config changes)
