from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="fact_country_weather",
<<<<<<< HEAD
    comment="Weather fact grain: one row per country per observation",
    table_properties={"quality": "gold"},
)
def fact_country_weather():
    weather = spark.read.table("silver_weather_latest")
=======
    comment="Weather fact grain: one row per country per observation date",
    table_properties={"quality": "gold"},
)
def fact_country_weather():
    weather = spark.read.table("silver_weather")
>>>>>>> 7956b4c (config changes)
    countries = spark.read.table("dim_country_gold")

    return (
        weather.alias("w")
        .join(countries.alias("c"), F.col("w.country_code") == F.col("c.country_code"), "inner")
        .select(
            F.col("c.country_code_iso3"),
            F.col("w.city"),
<<<<<<< HEAD
            F.col("w.observed_at"),
            F.col("w.temperature_c"),
            F.col("w.humidity_pct"),
            F.col("w.wind_speed_kmh"),
            F.col("w.weather_code"),
=======
            F.col("w.observation_date"),
            F.col("w.temperature_c_max"),
            F.col("w.temperature_c_min"),
            F.col("w.temperature_c_mean"),
            F.col("w.precipitation_mm"),
            F.col("w.wind_speed_max_kmh"),
>>>>>>> 7956b4c (config changes)
        )
    )


@dp.table(
    name="fact_tourism_arrivals",
    comment="Tourism fact grain: one row per country per observation year",
    table_properties={"quality": "gold"},
)
def fact_tourism_arrivals():
    tourism = spark.read.table("silver_world_bank")
    countries = spark.read.table("dim_country_gold")

    return (
        tourism.alias("t")
        .join(countries.alias("c"), F.col("t.country_iso3") == F.col("c.country_code_iso3"), "inner")
        .select(
            F.col("c.country_code_iso3"),
            F.col("c.country_name"),
            F.col("c.region"),
            F.col("t.obs_year"),
            F.col("t.indicator_value").alias("tourist_arrivals"),
        )
    )


@dp.table(
    name="fact_country_economics",
<<<<<<< HEAD
    comment="Economic fact grain combining currency strength with country attributes",
=======
    comment="Economic fact grain combining current currency strength with country attributes",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "gold"},
)
def fact_country_economics():
    countries = spark.read.table("dim_country_gold")
    rates = spark.read.table("dim_currency_gold").filter(F.col("__END_AT").isNull())

    return (
        countries.alias("c")
        .join(rates.alias("r"), F.col("c.currency_code") == F.col("r.currency_code"), "left")
        .select(
            F.col("c.country_code_iso3"),
            F.col("c.country_name"),
            F.col("c.region"),
<<<<<<< HEAD
            F.col("c.population"),
            F.col("c.currency_code"),
            F.col("r.rate_to_usd"),
=======
            F.col("c.currency_code"),
            F.col("r.rate_to_usd"),
            F.col("r.rate_date"),
>>>>>>> 7956b4c (config changes)
        )
    )
