from pyspark import pipelines as dp

from silver.silver_transformations import (
    clean_countries, clean_weather, explode_exchange_rates, clean_world_bank,
    latest_record_per_key,
)
from silver.silver_dimensions import DIM_COUNTRY_SCD1_CONFIG, DIM_EXCHANGE_RATE_SCD2_CONFIG
from schemas.silver_schemas import (
    COUNTRY_EXPECTATIONS, COUNTRY_DROP_EXPECTATIONS,
    WEATHER_EXPECTATIONS, WEATHER_DROP_EXPECTATIONS,
    EXCHANGE_RATE_EXPECTATIONS, EXCHANGE_RATE_DROP_EXPECTATIONS,
    WORLD_BANK_EXPECTATIONS, WORLD_BANK_DROP_EXPECTATIONS,
)


@dp.temporary_view(name="stg_countries")
<<<<<<< HEAD
@dp.expect("valid_cca3", COUNTRY_EXPECTATIONS["valid_cca3"])
@dp.expect_or_drop("cca3_not_null", COUNTRY_DROP_EXPECTATIONS["cca3_not_null"])
def stg_countries():
    return clean_countries(spark.read.table("bronze_countries"))
=======
@dp.expect("valid_country_code", COUNTRY_EXPECTATIONS["valid_country_code"])
@dp.expect_or_drop("country_code_not_null", COUNTRY_DROP_EXPECTATIONS["country_code_not_null"])
@dp.expect_or_drop("capital_city_not_null", COUNTRY_DROP_EXPECTATIONS["capital_city_not_null"])
def stg_countries():
    return clean_countries(spark.read.table("bronze_countries"), spark)
>>>>>>> 7956b4c (config changes)


@dp.temporary_view(name="stg_exchange_rates")
@dp.expect("positive_rate", EXCHANGE_RATE_EXPECTATIONS["positive_rate"])
@dp.expect_or_drop("currency_code_not_null", EXCHANGE_RATE_DROP_EXPECTATIONS["currency_code_not_null"])
<<<<<<< HEAD
=======
@dp.expect_or_drop("rate_date_not_null", EXCHANGE_RATE_DROP_EXPECTATIONS["rate_date_not_null"])
>>>>>>> 7956b4c (config changes)
def stg_exchange_rates():
    return explode_exchange_rates(spark.read.table("bronze_exchange_rates"))


dp.create_streaming_table(
    name="dim_country",
    comment="SCD Type 1 country dimension, current attributes only",
    table_properties={"quality": "silver"},
)

dp.apply_changes(
    target="dim_country",
    source="stg_countries",
    keys=DIM_COUNTRY_SCD1_CONFIG["keys"],
    sequence_by=DIM_COUNTRY_SCD1_CONFIG["sequence_by"],
    except_column_list=DIM_COUNTRY_SCD1_CONFIG["except_columns"],
    stored_as_scd_type=DIM_COUNTRY_SCD1_CONFIG["stored_as_scd_type"],
)

dp.create_streaming_table(
    name="dim_exchange_rate",
<<<<<<< HEAD
    comment="SCD Type 2 exchange rate dimension, full rate history preserved",
=======
    comment="SCD Type 2 exchange rate dimension, full historical rate versions preserved",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "silver"},
)

dp.apply_changes(
    target="dim_exchange_rate",
    source="stg_exchange_rates",
    keys=DIM_EXCHANGE_RATE_SCD2_CONFIG["keys"],
    sequence_by=DIM_EXCHANGE_RATE_SCD2_CONFIG["sequence_by"],
    except_column_list=DIM_EXCHANGE_RATE_SCD2_CONFIG["except_columns"],
    stored_as_scd_type=DIM_EXCHANGE_RATE_SCD2_CONFIG["stored_as_scd_type"],
    track_history_column_list=DIM_EXCHANGE_RATE_SCD2_CONFIG["track_history_columns"],
)


@dp.table(
    name="silver_weather",
<<<<<<< HEAD
    comment="Cleaned and standardized current weather observations",
=======
    comment="Cleaned and standardized daily historical weather observations",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "silver"},
)
@dp.expect_all(WEATHER_EXPECTATIONS)
@dp.expect_all_or_drop(WEATHER_DROP_EXPECTATIONS)
def silver_weather():
    return clean_weather(spark.readStream.table("bronze_weather"))


@dp.materialized_view(
    name="silver_weather_latest",
<<<<<<< HEAD
    comment="Most recent weather observation per country, deduplicated",
=======
    comment="Most recent daily weather observation per country, deduplicated",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "silver"},
)
def silver_weather_latest():
    df = clean_weather(spark.read.table("bronze_weather"))
<<<<<<< HEAD
    return latest_record_per_key(df, ["country_code"], "observed_at")
=======
    return latest_record_per_key(df, ["country_code"], "observation_date")
>>>>>>> 7956b4c (config changes)


@dp.table(
    name="silver_world_bank",
    comment="Cleaned World Bank international tourist arrivals observations",
    table_properties={"quality": "silver"},
)
@dp.expect_all(WORLD_BANK_EXPECTATIONS)
@dp.expect_all_or_drop(WORLD_BANK_DROP_EXPECTATIONS)
def silver_world_bank():
    return clean_world_bank(spark.readStream.table("bronze_world_bank"))


@dp.materialized_view(
    name="silver_world_bank_latest",
    comment="Latest available tourist arrivals figure per country",
    table_properties={"quality": "silver"},
)
def silver_world_bank_latest():
    df = clean_world_bank(spark.read.table("bronze_world_bank"))
    return latest_record_per_key(df, ["country_iso3"], "obs_year")
