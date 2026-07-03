-- Bronze row counts
SELECT 'bronze_countries' AS table_name, count(*) AS row_count FROM travel_lakehouse.bronze.bronze_countries
UNION ALL
SELECT 'bronze_weather', count(*) FROM travel_lakehouse.bronze.bronze_weather
UNION ALL
SELECT 'bronze_exchange_rates', count(*) FROM travel_lakehouse.bronze.bronze_exchange_rates
UNION ALL
SELECT 'bronze_world_bank', count(*) FROM travel_lakehouse.bronze.bronze_world_bank;

-- Silver SCD1 dimension: current country attributes
SELECT country_code_iso3, country_name, capital_city, currency_code
FROM travel_lakehouse.silver.dim_country
ORDER BY country_name
LIMIT 20;

-- Silver SCD2 dimension: exchange rate history for a single currency
SELECT currency_code, rate_to_usd, __START_AT, __END_AT
FROM travel_lakehouse.silver.dim_exchange_rate
WHERE currency_code = 'EUR'
ORDER BY __START_AT;

-- Gold star schema: fact table joined to conformed dimension
SELECT f.country_name, f.region, f.obs_year, f.tourist_arrivals
FROM travel_lakehouse.gold.fact_tourism_arrivals f
ORDER BY f.tourist_arrivals DESC
LIMIT 20;

-- KPI: regional tourism summary
SELECT * FROM travel_lakehouse.gold.kpi_region_tourism_summary
ORDER BY total_arrivals DESC;

-- KPI: climate by region
SELECT * FROM travel_lakehouse.gold.kpi_climate_by_region
ORDER BY avg_temperature_c DESC;

-- Data quality: orphaned facts check (should return 0 rows)
SELECT f.country_code_iso3
FROM travel_lakehouse.gold.fact_country_weather f
LEFT ANTI JOIN travel_lakehouse.gold.dim_country_gold d
  ON f.country_code_iso3 = d.country_code_iso3;

-- Data quality: duplicate check on SCD1 dimension (should return 0 rows)
SELECT country_code_iso3, count(*) AS cnt
FROM travel_lakehouse.silver.dim_country
GROUP BY country_code_iso3
HAVING count(*) > 1;
<<<<<<< HEAD
=======

-- Backfill depth check: how many distinct days of weather history landed per country
SELECT country_code_iso3, count(DISTINCT observation_date) AS days_backfilled,
       min(observation_date) AS earliest_date, max(observation_date) AS latest_date
FROM travel_lakehouse.gold.fact_country_weather
GROUP BY country_code_iso3
ORDER BY days_backfilled DESC
LIMIT 20;

-- Backfill depth check: how many SCD2 rate versions exist per currency
SELECT currency_code, count(*) AS version_count,
       min(__START_AT) AS first_seen, max(__START_AT) AS most_recent_version
FROM travel_lakehouse.silver.dim_exchange_rate
GROUP BY currency_code
ORDER BY version_count DESC
LIMIT 20;
>>>>>>> 7956b4c (config changes)
