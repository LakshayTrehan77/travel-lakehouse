-- Compact small files and cluster on high-cardinality join keys
OPTIMIZE travel_lakehouse.silver.dim_country ZORDER BY (country_code_iso3);
OPTIMIZE travel_lakehouse.silver.dim_exchange_rate ZORDER BY (currency_code);
OPTIMIZE travel_lakehouse.gold.fact_country_weather ZORDER BY (country_code_iso3);
OPTIMIZE travel_lakehouse.gold.fact_tourism_arrivals ZORDER BY (country_code_iso3, obs_year);
OPTIMIZE travel_lakehouse.gold.fact_country_economics ZORDER BY (country_code_iso3);

-- Remove stale files no longer referenced by the Delta log
VACUUM travel_lakehouse.silver.dim_country RETAIN 168 HOURS;
VACUUM travel_lakehouse.silver.dim_exchange_rate RETAIN 168 HOURS;
VACUUM travel_lakehouse.gold.fact_country_weather RETAIN 168 HOURS;
VACUUM travel_lakehouse.gold.fact_tourism_arrivals RETAIN 168 HOURS;
VACUUM travel_lakehouse.gold.fact_country_economics RETAIN 168 HOURS;

-- Inspect table history for audit purposes
DESCRIBE HISTORY travel_lakehouse.silver.dim_exchange_rate;
