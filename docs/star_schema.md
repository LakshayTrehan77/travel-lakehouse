# Gold Layer Star Schema

```mermaid
erDiagram
    DIM_COUNTRY_GOLD ||--o{ FACT_COUNTRY_WEATHER : "country_code_iso3"
    DIM_COUNTRY_GOLD ||--o{ FACT_TOURISM_ARRIVALS : "country_code_iso3"
    DIM_COUNTRY_GOLD ||--o{ FACT_COUNTRY_ECONOMICS : "country_code_iso3"
    DIM_CURRENCY_GOLD ||--o{ FACT_COUNTRY_ECONOMICS : "currency_code"
    DIM_DATE_GOLD ||--o{ FACT_TOURISM_ARRIVALS : "obs_year"

    DIM_COUNTRY_GOLD {
        string country_code_iso3 PK
        string country_code
        string country_name
<<<<<<< HEAD
        string official_name
        string capital_city
        string region
        string subregion
        bigint population
        double area_sq_km
        string currency_code
=======
        string capital_city
        string region
        string income_level
        string lending_type
        string currency_code
        string currency_name
>>>>>>> 7956b4c (config changes)
        double latitude
        double longitude
    }

    DIM_CURRENCY_GOLD {
        string currency_code PK
        double rate_to_usd
<<<<<<< HEAD
        timestamp rate_updated_at
=======
        date rate_date
>>>>>>> 7956b4c (config changes)
        timestamp __START_AT
        timestamp __END_AT
    }

    DIM_DATE_GOLD {
        int date_key PK
        int obs_year
        int decade
    }

    FACT_COUNTRY_WEATHER {
        string country_code_iso3 FK
        string city
<<<<<<< HEAD
        timestamp observed_at
        double temperature_c
        double humidity_pct
        double wind_speed_kmh
        int weather_code
=======
        date observation_date
        double temperature_c_max
        double temperature_c_min
        double temperature_c_mean
        double precipitation_mm
        double wind_speed_max_kmh
>>>>>>> 7956b4c (config changes)
    }

    FACT_TOURISM_ARRIVALS {
        string country_code_iso3 FK
        string country_name
        string region
        int obs_year FK
        double tourist_arrivals
    }

    FACT_COUNTRY_ECONOMICS {
        string country_code_iso3 FK
        string country_name
        string region
<<<<<<< HEAD
        bigint population
        string currency_code FK
        double rate_to_usd
=======
        string currency_code FK
        double rate_to_usd
        date rate_date
>>>>>>> 7956b4c (config changes)
    }
```

## Table Inventory

### Dimensions
<<<<<<< HEAD
- `dim_country_gold` — conformed country attributes (sourced from SCD1 `dim_country`)
- `dim_currency_gold` — full exchange-rate history (sourced from SCD2 `dim_exchange_rate`)
- `dim_date_gold` — calendar year dimension derived from observed tourism years

### Facts
- `fact_country_weather` — current weather grain per country/city
- `fact_tourism_arrivals` — international tourist arrivals grain per country/year
- `fact_country_economics` — currency strength grain per country
=======
- `dim_country_gold` — conformed country attributes (sourced from SCD1 `dim_country`, currency joined from the static reference table in `common/reference_data.py`)
- `dim_currency_gold` — full exchange-rate history, one version per rate change (sourced from SCD2 `dim_exchange_rate`)
- `dim_date_gold` — calendar year dimension derived from observed tourism years

### Facts
- `fact_country_weather` — daily historical weather grain per country/city/date (backfillable from 1940 onward via the Open-Meteo archive)
- `fact_tourism_arrivals` — international tourist arrivals grain per country/year
- `fact_country_economics` — current currency strength grain per country (latest open SCD2 version)
>>>>>>> 7956b4c (config changes)

### KPI / Aggregated Tables
- `kpi_region_tourism_summary`
- `kpi_climate_by_region`
- `kpi_currency_strength_ranking`
- `kpi_top_tourism_destinations`
