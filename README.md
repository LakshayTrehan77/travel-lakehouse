# Global Travel & Tourism Analytics Lakehouse

A production-style Medallion Architecture lakehouse built entirely on **Databricks Free Edition**, using **Serverless Compute**, **Unity Catalog**, **Databricks Volumes**, **Delta Lake**, and **Spark Declarative Pipelines** (`from pyspark import pipelines as dp`).

<<<<<<< HEAD
The lakehouse joins four free, key-less public APIs on shared business keys (`country_code_iso3`, `country_code`, `currency_code`) to produce a star schema for tourism, climate and currency analytics.

| Source | API | Business Key |
|---|---|---|
| Country reference data | [REST Countries](https://restcountries.com) | `cca3`, `cca2`, `currencies` |
| Current weather | [Open-Meteo](https://open-meteo.com) | `country_code`, `city` |
| Currency exchange rates | [open.er-api.com](https://www.exchangerate-api.com/docs/free) | `currency_code` |
| Tourism / economic indicators | [World Bank API](https://api.worldbank.org) | `countryiso3code` |

None of these APIs require an API key, so the project runs end-to-end on Free Edition with no external credentials.
=======
The lakehouse joins four free, key-less public APIs — all of which support genuine historical backfilling, not just "latest" snapshots — on shared business keys (`country_code_iso3`, `country_code`, `currency_code`) to produce a star schema for tourism, climate and currency analytics.

| Source | API | Business Key | Historical / Backfill Support |
|---|---|---|---|
| Country reference data | [World Bank Country API](https://api.worldbank.org/v2/country) | `id` (iso3), `iso2Code` | Reference dimension, re-synced each run |
| Historical weather | [Open-Meteo Historical Weather Archive](https://open-meteo.com/en/docs/historical-weather-api) | `country_code`, `city`, `observation_date` | ERA5 reanalysis back to 1940, queried by `start_date`/`end_date` |
| Currency exchange rates | [Frankfurter API](https://frankfurter.dev) | `currency_code`, `rate_date` | ECB reference rates back to 1999-01-04, queried by `{start}..{end}` date range |
| Tourism / economic indicators | [World Bank Indicator API](https://api.worldbank.org/v2/country/all/indicator) | `countryiso3code`, `obs_year` | Full annual time series, queried by `date={start}:{end}` |

All four are free, require no API key or signup, and are actively maintained (no deprecated endpoints). None of them require external credentials, so the project runs end-to-end on Free Edition with zero secrets to manage.

> **Note on the country dimension**: earlier drafts of this project used `restcountries.com` for country reference data. That project has since moved its actively maintained free tier behind an API key (a new `api.restcountries.com/v5` product requires a bearer token), so this version sources country attributes from the World Bank Country API instead — the same key-less, no-signup API family already used for the tourism indicator, which keeps the whole lakehouse to genuinely free, current, backfill-capable sources. Currency codes (which the World Bank Country API doesn't provide) come from a small static ISO 4217 reference table checked into the repo (`common/reference_data.py`) rather than a second fragile API — this is standard practice for slowly-changing reference data that almost never changes.
>>>>>>> 7956b4c (config changes)

---

## 1. Folder Structure

```text
travel-lakehouse/
├── README.md
├── requirements.txt
├── common/
│   ├── config.py            # catalog/schema/volume paths, API settings
│   ├── logging_utils.py     # structured logger factory
│   ├── http_client.py       # retry/backoff HTTP client + pagination
│   ├── delta_utils.py       # audit columns, MERGE, OPTIMIZE, VACUUM helpers
<<<<<<< HEAD
│   └── incremental_utils.py # simulated-today date, backfill date, per-source watermark read/write
=======
│   ├── incremental_utils.py # simulated-today date, backfill date, per-source watermark read/write
│   └── reference_data.py    # static ISO country-to-currency lookup table
>>>>>>> 7956b4c (config changes)
├── configs/
│   ├── pipeline_config.json       # catalog, schema, volume, http settings
│   ├── api_config.json            # API endpoints and parameters
│   └── incremental_config.yaml    # backfill date, per-source watermark, simulated today date
├── schemas/
│   ├── bronze_schemas.py    # StructType schemas per bronze source
│   └── silver_schemas.py    # DQ expectation rule dictionaries
├── bronze/
│   ├── ingest_countries.py
│   ├── ingest_weather.py
│   ├── ingest_exchange_rates.py
│   └── ingest_world_bank.py
├── silver/
│   ├── silver_transformations.py  # cleaning / standardization functions
│   └── silver_dimensions.py       # SCD1 / SCD2 key configuration
├── gold/
│   ├── gold_dimensions.py
│   ├── gold_facts.py
│   └── gold_kpis.py
├── pipelines/
│   ├── bronze_pipeline.py   # Declarative Pipeline entry: bronze
│   ├── silver_pipeline.py   # Declarative Pipeline entry: silver
│   └── gold_pipeline.py     # Declarative Pipeline entry: gold
├── jobs/
│   ├── setup_volumes.py     # provisions catalog/schema/volume
│   ├── validate.py          # post-load validation checks
│   └── optimize.py          # OPTIMIZE / ZORDER / VACUUM
├── sql/
│   ├── validation_queries.sql
│   └── maintenance.sql
├── tests/
│   ├── conftest.py
│   ├── test_transformations.py
│   └── test_aggregations.py
└── docs/
    ├── architecture.md
    ├── data_lineage.md
    └── star_schema.md
```

---

## 2. Workspace Setup

1. Log into your **Databricks Free Edition** workspace.
2. In the workspace browser, create a folder: `Workspace/Users/<you>/travel-lakehouse`.
3. Recreate the folder structure above inside it (Repos or Workspace Files both work; Git folder import via **Repos > Add Repo** is the fastest path if you push this project to a Git provider).
4. Upload every file from this project keeping the exact relative paths shown above. Python files under `common/`, `schemas/`, `bronze/`, `silver/`, `gold/` are plain modules imported by the pipeline and job files — they must live at the same relative paths for the imports (`from common.config import ...`) to resolve.
5. `configs/*.json` and `configs/incremental_config.yaml` must sit next to `common/config.py`'s parent folder (i.e. at the project root `configs/`) since `common/config.py` and `common/incremental_utils.py` resolve the path relative to themselves.

---

## 3. Databricks Volumes

Run `jobs/setup_volumes.py` once as a **Python script** (Workspace Files run, or as Step 1 of the Job below). It creates:

- Catalog: `travel_lakehouse`
- Schemas: `travel_lakehouse.bronze`, `travel_lakehouse.silver`, `travel_lakehouse.gold`
- Volume: `travel_lakehouse.bronze.raw_data`

Folder structure created inside the volume:

```text
/Volumes/travel_lakehouse/bronze/raw_data/
<<<<<<< HEAD
├── countries/         # raw JSON from REST Countries API
├── weather/           # raw JSON from Open-Meteo API
├── exchange_rates/     # raw JSON from open.er-api.com
=======
├── countries/         # raw JSON from the World Bank Country API
├── weather/           # raw JSON from the Open-Meteo Historical Weather Archive API
├── exchange_rates/     # raw JSON from the Frankfurter historical exchange rate API
>>>>>>> 7956b4c (config changes)
├── world_bank/         # raw JSON from World Bank API
└── _checkpoints/        # Auto Loader schema/checkpoint location
```

Each bronze ingestion script (`bronze/ingest_*.py`) writes timestamped JSON files into its respective folder, e.g. `countries/countries_20260702T060000Z.json`. This satisfies the "raw JSON in Volumes before Delta" requirement.

---

## 4. Incremental Loading Configuration

Incremental behavior is driven entirely by `configs/incremental_config.yaml` — no code changes are needed to backfill, replay, or test on small windows of data.

```yaml
simulated_today_date: ""
backfill_start_date: "2026-01-01"
last_loaded:
  countries: ""
  weather: ""
  exchange_rates: ""
  world_bank: ""
```

| Field | Purpose |
|---|---|
| `simulated_today_date` | When set to `"YYYY-MM-DD"`, every bronze ingestion script treats that date as "today" instead of the real current date. **Leave it as `""` to use the real current UTC date** (this is the default/production behavior). |
| `backfill_start_date` | The earliest date a source will load from the very first time it runs (i.e. when its `last_loaded` entry is still empty). |
| `last_loaded.<source>` | The watermark date each source has successfully loaded through. Updated automatically by the ingestion script after every successful run — you normally never edit these by hand, except to force a source to reprocess by blanking it out. |

This logic lives in `common/incremental_utils.py`:

- `get_run_date()` — returns `simulated_today_date` if non-empty, otherwise `date.today()`.
- `get_last_loaded_date(source)` — returns the source's watermark, falling back to `backfill_start_date` on first run.
- `should_run_daily_source(source, run_date)` — used by `countries`, `weather`, and `exchange_rates` (daily snapshot sources) to skip re-ingestion if already loaded through `run_date`.
- `update_last_loaded_date(source, run_date)` — called after a successful ingestion; rewrites only that source's line in the YAML using a targeted regex substitution, so comments and every other field are left untouched.

`bronze/ingest_world_bank.py` uses the watermark differently since World Bank data is year-grained: it computes a `start_year:end_year` date range from `last_loaded_date` through `run_date` and only requests that window from the API, so a country that's already current makes no request at all.

### How to test incremental loading on small data

1. Open `configs/incremental_config.yaml` and set `backfill_start_date` to a recent date (e.g. `"2026-06-28"`) so World Bank's first fetch window is small.
2. Set `simulated_today_date: "2026-06-28"` and run the four `bronze/ingest_*.py` scripts once. Confirm each `last_loaded.<source>` value updates to `2026-06-28` and exactly one file lands per source folder in the Volume.
3. Advance the clock without waiting a real day: set `simulated_today_date: "2026-06-29"` and re-run the scripts. `countries`, `weather`, and `exchange_rates` should each write exactly one new file for the new date; `world_bank` will only re-fetch if a new year boundary was crossed.
4. Re-run the scripts a third time **without changing `simulated_today_date`** — every source should log a skip message and write nothing, proving the watermark check works.
5. Set `simulated_today_date: ""` to return to real-time production behavior.

---



Databricks Free Edition pipelines are configured under **Jobs & Pipelines > Create > ETL Pipeline**.

| Setting | Value |
|---|---|
| Pipeline name | `travel_lakehouse_pipeline` |
| Pipeline entry point | `pipelines/bronze_pipeline.py`, `pipelines/silver_pipeline.py`, `pipelines/gold_pipeline.py` added as **source code assets** (all three, in any order — the pipeline resolves the dependency graph from table names, not file order) |
| Catalog | `travel_lakehouse` |
| Target schema | `silver` for the silver/gold source files' default, but every `@dp.table` explicitly targets `bronze`, `silver`, or `gold` via the schema each script runs against — set the pipeline **default schema to `bronze`** and let each file's tables land per the catalog helpers in `common/config.py` if you additionally namespace tables, or simplest: create **one pipeline per layer** (recommended below) |
| Compute | Serverless (toggle "Serverless" — no cluster policy needed) |
| Photon | Enabled (default under serverless) |

### Recommended setup: three pipelines, chained by a Job

Because bronze, silver and gold each write to a different schema and Declarative Pipelines assign a single default target schema per pipeline, define **three separate pipelines** so table resolution stays unambiguous:

| Pipeline | Source file(s) attached | Target catalog.schema |
|---|---|---|
| `bronze_pipeline` | `pipelines/bronze_pipeline.py` | `travel_lakehouse.bronze` |
| `silver_pipeline` | `pipelines/silver_pipeline.py` | `travel_lakehouse.silver` |
| `gold_pipeline` | `pipelines/gold_pipeline.py` (which imports `gold/gold_dimensions.py`, `gold/gold_facts.py`, `gold/gold_kpis.py`) | `travel_lakehouse.gold` |

For each pipeline: **Settings > Destination > Catalog = `travel_lakehouse`, Schema = (bronze/silver/gold)**, **Compute = Serverless**, **Channel = Current**.

Add all three pipelines' source files as "Source code" paths pointing at the corresponding file in `pipelines/`. The silver pipeline reads `bronze_*` tables with three-level names resolved automatically because Unity Catalog lets a pipeline in the `silver` schema read tables from `bronze` via `spark.read.table("travel_lakehouse.bronze.bronze_countries")` — update the `spark.read.table(...)` calls in `pipelines/silver_pipeline.py` and `gold/*.py` to fully-qualified names if you split pipelines this way (single-pipeline-per-layer is the Free Edition friendly pattern). If you prefer one pipeline for everything, attach all three files to a single pipeline with target schema `bronze` and qualify silver/gold table writes with `name="travel_lakehouse.silver.dim_country"` style fully qualified names inside the `@dp.table(name=...)` decorators instead.

---

## 6. Databricks Workflow (Jobs)

Create a Job named `travel_lakehouse_workflow` with the following tasks:

| Step | Workflow Task | Task Type | Attach this File | Depends On | Expected Output |
|---|---|---|---|---|---|
| 1 | Setup Environment | Python Script | `jobs/setup_volumes.py` | None | Catalog, schemas and volume with landing folders created |
| 2 | Ingest Countries | Python Script | `bronze/ingest_countries.py` | Step 1 | New JSON file in `.../raw_data/countries/` dated `get_run_date()`, or a skip log line if `last_loaded.countries` already covers that date |
| 3 | Ingest Weather | Python Script | `bronze/ingest_weather.py` | Step 2 | New JSON file in `.../raw_data/weather/` (reads capitals from latest countries file), or a skip log line if already loaded for `get_run_date()` |
| 4 | Ingest Exchange Rates | Python Script | `bronze/ingest_exchange_rates.py` | Step 1 | New JSON file in `.../raw_data/exchange_rates/`, or a skip log line if already loaded for `get_run_date()` |
| 5 | Ingest World Bank | Python Script | `bronze/ingest_world_bank.py` | Step 1 | New JSON file in `.../raw_data/world_bank/` covering only the year range since `last_loaded.world_bank`, or a skip log line if no new years are in range |
| 6 | Bronze Pipeline | Pipeline | `bronze_pipeline` (Declarative Pipeline) | Steps 2, 3, 4, 5 | `bronze_countries`, `bronze_weather`, `bronze_exchange_rates`, `bronze_world_bank` Delta tables |
| 7 | Silver Pipeline | Pipeline | `silver_pipeline` (Declarative Pipeline) | Step 6 | `dim_country` (SCD1), `dim_exchange_rate` (SCD2), `silver_weather(_latest)`, `silver_world_bank(_latest)` |
| 8 | Gold Pipeline | Pipeline | `gold_pipeline` (Declarative Pipeline) | Step 7 | Star schema facts, dims and KPI materialized views |
| 9 | Validation | Python Script | `jobs/validate.py` | Step 8 | Raises on empty tables, orphaned facts, or incomplete SCD2 history |
| 10 | Delta Optimization | Python Script | `jobs/optimize.py` | Step 9 | OPTIMIZE + ZORDER + VACUUM applied to silver/gold tables |

**Why each file is attached where it is:**

- Steps 2–5 are independent Python script tasks (not part of the Declarative Pipeline) because API ingestion involves imperative retry loops, pagination and `dbutils.fs` writes that belong outside the declarative dataflow graph. They must finish before the bronze pipeline runs so Auto Loader has files to discover.
- Step 6–8 are Pipeline task types pointing at the three pipelines configured in Section 4. Each depends on the previous layer's tables existing.
- Step 9 runs as a plain Python script because validation logic (row-count assertions, referential integrity, raising exceptions to fail the job) is imperative control flow that a declarative pipeline doesn't express well.
- Step 10 runs last so maintenance operates on fully-loaded, validated tables only.

Set every Python Script task's **compute** to **Serverless** in the task configuration.

---

## 7. Execution Order (From an Empty Workspace)

1. Upload all project files preserving folder structure (Section 2).
2. Run `jobs/setup_volumes.py` once, manually, to bootstrap catalog/schema/volume — or let it run as Step 1 of the Job.
3. Create the three Declarative Pipelines described in Section 4 (`bronze_pipeline`, `silver_pipeline`, `gold_pipeline`), each on Serverless compute, each targeting its schema.
4. Create the Job described in Section 5, wiring the 10 tasks and their dependencies exactly as listed.
5. Run the Job. On first run, expect:
   - Steps 2–5 populate the Volume with JSON.
   - Step 6 creates 4 bronze Delta tables.
   - Step 7 creates 2 SCD dimensions + 4 silver tables/materialized views.
   - Step 8 creates 3 gold dimensions, 3 gold facts, 4 KPI materialized views.
   - Step 9 passes with no exceptions.
   - Step 10 compacts and Z-Orders the tables.
6. Schedule the Job (e.g. daily) — incremental checks in `ingest_weather.py` and `ingest_exchange_rates.py` skip re-fetching if already ingested for the current UTC date, and Auto Loader checkpoints ensure bronze tables only process new files.

---

## 8. Delta Tables Created

**Bronze** (`travel_lakehouse.bronze`): `bronze_countries`, `bronze_weather`, `bronze_exchange_rates`, `bronze_world_bank`

**Silver** (`travel_lakehouse.silver`): `dim_country` (SCD1), `dim_exchange_rate` (SCD2), `silver_weather`, `silver_world_bank`

**Silver Temporary Views**: `stg_countries`, `stg_exchange_rates`

**Silver Materialized Views**: `silver_weather_latest`, `silver_world_bank_latest`

**Gold** (`travel_lakehouse.gold`): `dim_country_gold`, `dim_currency_gold`, `dim_date_gold`, `fact_country_weather`, `fact_tourism_arrivals`, `fact_country_economics`

**Gold Materialized Views (KPIs)**: `kpi_region_tourism_summary`, `kpi_climate_by_region`, `kpi_currency_strength_ranking`, `kpi_top_tourism_destinations`

See `docs/star_schema.md` for the full ER diagram and `docs/data_lineage.md` for column-level lineage.

---

## 9. Validation

Run `sql/validation_queries.sql` in a SQL editor connected to serverless SQL warehouse, or run `jobs/validate.py` as a script/task. Both check row counts, referential integrity between facts and `dim_country_gold`, and that the SCD2 `dim_exchange_rate` table has exactly one open (`__END_AT IS NULL`) record per currency.

---

## 10. Local Testing

```bash
pip install -r requirements.txt
pytest tests/ -v
```

Tests run against a local `SparkSession` (`local[2]`) and cover the pure transformation functions in `silver/silver_transformations.py`, the aggregation logic mirrored from `gold/gold_kpis.py`, and the incremental watermark logic in `common/incremental_utils.py` (`tests/test_incremental_utils.py` runs against an isolated temp YAML file, so it never touches your real `configs/incremental_config.yaml`). They do not require a Databricks workspace.

---

## 11. Delta Maintenance

`jobs/optimize.py` and `sql/maintenance.sql` apply `OPTIMIZE ... ZORDER BY`, `VACUUM ... RETAIN 168 HOURS`, and schema evolution is enabled globally via `common/delta_utils.enable_schema_evolution`. Z-Order columns are chosen on the highest-selectivity join keys (`country_code_iso3`, `currency_code`, `obs_year`) to accelerate the fact-to-dimension joins in Section 7.
