from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

<<<<<<< HEAD

def clean_countries(bronze_df: DataFrame) -> DataFrame:
    return (
        bronze_df
        .withColumn("country_name", F.col("name.common"))
        .withColumn("official_name", F.col("name.official"))
        .withColumn("capital_city", F.element_at(F.col("capital"), 1))
        .withColumn("currency_code", F.map_keys(F.col("currencies")).getItem(0))
        .withColumn("currency_name", F.map_values(F.col("currencies")).getItem(0).getItem("name"))
        .withColumn("latitude", F.element_at(F.col("latlng"), 1))
        .withColumn("longitude", F.element_at(F.col("latlng"), 2))
        .withColumn("population", F.col("population").cast("bigint"))
        .withColumn("area_sq_km", F.col("area").cast("double"))
        .select(
            F.col("cca2").alias("country_code"),
            F.col("cca3").alias("country_code_iso3"),
            "country_name",
            "official_name",
            "capital_city",
            "region",
            "subregion",
            "population",
            "area_sq_km",
            "currency_code",
            "currency_name",
            "latitude",
            "longitude",
            F.col("_ingested_at"),
            F.col("_ingestion_date"),
        )
        .filter(F.col("country_code_iso3").isNotNull())
        .dropDuplicates(["country_code_iso3"])
    )


def clean_weather(bronze_df: DataFrame) -> DataFrame:
    return (
        bronze_df
        .withColumn("observed_at", F.to_timestamp(F.col("current.time")))
        .withColumn("temperature_c", F.col("current.temperature_2m").cast("double"))
        .withColumn("humidity_pct", F.col("current.relative_humidity_2m").cast("double"))
        .withColumn("wind_speed_kmh", F.col("current.wind_speed_10m").cast("double"))
        .withColumn("weather_code", F.col("current.weather_code").cast("int"))
=======
from common.reference_data import get_currency_reference_df


def clean_countries(bronze_df: DataFrame, spark) -> DataFrame:
    currency_ref = get_currency_reference_df(spark)

    base = (
        bronze_df
        .withColumn("country_code", F.col("iso2Code"))
        .withColumn("country_code_iso3", F.col("id"))
        .withColumn("country_name", F.col("name"))
        .withColumn("capital_city", F.col("capitalCity"))
        .withColumn("region", F.col("region.value"))
        .withColumn("income_level", F.col("incomeLevel.value"))
        .withColumn("lending_type", F.col("lendingType.value"))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .filter(F.col("country_code_iso3").isNotNull() & F.col("capital_city").isNotNull())
        .filter(F.col("region") != "Aggregates")
        .dropDuplicates(["country_code_iso3"])
    )

    return (
        base.alias("b")
        .join(currency_ref.alias("c"), F.col("b.country_code") == F.col("c.country_code"), "left")
        .select(
            F.col("b.country_code"),
            F.col("b.country_code_iso3"),
            F.col("b.country_name"),
            F.col("b.capital_city"),
            F.col("b.region"),
            F.col("b.income_level"),
            F.col("b.lending_type"),
            F.col("b.latitude"),
            F.col("b.longitude"),
            F.col("c.currency_code"),
            F.col("c.currency_name"),
            F.col("b._ingested_at"),
            F.col("b._ingestion_date"),
        )
    )


def clean_weather(bronze_df: DataFrame) -> DataFrame:
    exploded = bronze_df.select(
        "country_code",
        "city",
        "latitude",
        "longitude",
        "timezone",
        F.arrays_zip(
            F.col("daily.time").alias("observation_date"),
            F.col("daily.temperature_2m_max").alias("temperature_c_max"),
            F.col("daily.temperature_2m_min").alias("temperature_c_min"),
            F.col("daily.temperature_2m_mean").alias("temperature_c_mean"),
            F.col("daily.precipitation_sum").alias("precipitation_mm"),
            F.col("daily.windspeed_10m_max").alias("wind_speed_max_kmh"),
        ).alias("daily_obs"),
        "_ingested_at",
        "_ingestion_date",
    ).withColumn("daily_obs", F.explode("daily_obs"))

    return (
        exploded
>>>>>>> 7956b4c (config changes)
        .select(
            "country_code",
            "city",
            "latitude",
            "longitude",
<<<<<<< HEAD
            "observed_at",
            "temperature_c",
            "humidity_pct",
            "wind_speed_kmh",
            "weather_code",
            "timezone",
            F.col("_ingested_at"),
            F.col("_ingestion_date"),
        )
        .filter(F.col("country_code").isNotNull())
=======
            "timezone",
            F.to_date(F.col("daily_obs.observation_date")).alias("observation_date"),
            F.col("daily_obs.temperature_c_max").cast("double").alias("temperature_c_max"),
            F.col("daily_obs.temperature_c_min").cast("double").alias("temperature_c_min"),
            F.col("daily_obs.temperature_c_mean").cast("double").alias("temperature_c_mean"),
            F.col("daily_obs.precipitation_mm").cast("double").alias("precipitation_mm"),
            F.col("daily_obs.wind_speed_max_kmh").cast("double").alias("wind_speed_max_kmh"),
            "_ingested_at",
            "_ingestion_date",
        )
        .filter(F.col("country_code").isNotNull() & F.col("observation_date").isNotNull())
        .dropDuplicates(["country_code", "observation_date"])
>>>>>>> 7956b4c (config changes)
    )


def explode_exchange_rates(bronze_df: DataFrame) -> DataFrame:
    exploded = bronze_df.select(
<<<<<<< HEAD
        F.col("base_code").alias("base_currency"),
        F.explode(F.col("rates")).alias("currency_code", "rate_to_usd"),
        F.to_timestamp(F.col("time_last_update_utc"), "EEE, dd MMM yyyy HH:mm:ss xx").alias("rate_updated_at"),
        F.col("_ingestion_date"),
        F.col("_ingested_at"),
    )
    return exploded.filter(F.col("currency_code").isNotNull())
=======
        F.col("base_currency"),
        F.explode(F.col("rates")).alias("rate_date", "currency_rates"),
        F.col("_ingestion_date"),
        F.col("_ingested_at"),
    )

    return (
        exploded
        .select(
            "base_currency",
            F.to_date(F.col("rate_date")).alias("rate_date"),
            F.explode(F.col("currency_rates")).alias("currency_code", "rate_to_usd"),
            "_ingestion_date",
            "_ingested_at",
        )
        .filter(F.col("currency_code").isNotNull() & F.col("rate_date").isNotNull())
        .dropDuplicates(["currency_code", "rate_date"])
    )
>>>>>>> 7956b4c (config changes)


def clean_world_bank(bronze_df: DataFrame) -> DataFrame:
    return (
        bronze_df
        .withColumn("country_iso3", F.col("countryiso3code"))
        .withColumn("country_name", F.col("country.value"))
        .withColumn("indicator_code", F.col("indicator.id"))
        .withColumn("indicator_name", F.col("indicator.value"))
        .withColumn("obs_year", F.col("date").cast("int"))
        .withColumn("indicator_value", F.col("value").cast("double"))
        .select(
            "country_iso3",
            "country_name",
            "indicator_code",
            "indicator_name",
            "obs_year",
            "indicator_value",
            F.col("_ingested_at"),
            F.col("_ingestion_date"),
        )
        .filter(F.col("country_iso3").isNotNull() & F.col("indicator_value").isNotNull())
        .dropDuplicates(["country_iso3", "indicator_code", "obs_year"])
    )


def latest_record_per_key(df: DataFrame, key_cols: list, order_col: str) -> DataFrame:
    window = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_row_rank", F.row_number().over(window))
        .filter(F.col("_row_rank") == 1)
        .drop("_row_rank")
    )
