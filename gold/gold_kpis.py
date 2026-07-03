from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="kpi_region_tourism_summary",
    comment="Average and total tourist arrivals per region, most recent year",
    table_properties={"quality": "gold"},
)
def kpi_region_tourism_summary():
    fact = spark.read.table("fact_tourism_arrivals")
    latest_year = fact.agg(F.max("obs_year")).collect()[0][0]

    return (
        fact.filter(F.col("obs_year") == latest_year)
        .groupBy("region")
        .agg(
            F.sum("tourist_arrivals").alias("total_arrivals"),
            F.avg("tourist_arrivals").alias("avg_arrivals_per_country"),
            F.count("country_code_iso3").alias("country_count"),
        )
        .withColumn("obs_year", F.lit(latest_year))
    )


@dp.materialized_view(
    name="kpi_climate_by_region",
<<<<<<< HEAD
    comment="Average current temperature and humidity per region",
=======
    comment="Average daily temperature and total precipitation per region across the backfilled window",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "gold"},
)
def kpi_climate_by_region():
    weather = spark.read.table("fact_country_weather")
    countries = spark.read.table("dim_country_gold")

    return (
        weather.alias("w")
        .join(countries.alias("c"), "country_code_iso3")
        .groupBy("c.region")
        .agg(
<<<<<<< HEAD
            F.avg("w.temperature_c").alias("avg_temperature_c"),
            F.avg("w.humidity_pct").alias("avg_humidity_pct"),
=======
            F.avg("w.temperature_c_mean").alias("avg_temperature_c"),
            F.avg("w.temperature_c_max").alias("avg_temperature_c_max"),
            F.avg("w.temperature_c_min").alias("avg_temperature_c_min"),
            F.sum("w.precipitation_mm").alias("total_precipitation_mm"),
>>>>>>> 7956b4c (config changes)
            F.count("*").alias("observation_count"),
        )
    )


@dp.materialized_view(
    name="kpi_currency_strength_ranking",
    comment="Countries ranked by currency units per USD, strongest currency first",
    table_properties={"quality": "gold"},
)
def kpi_currency_strength_ranking():
    from pyspark.sql.window import Window

    econ = spark.read.table("fact_country_economics").filter(F.col("rate_to_usd").isNotNull())
    window = Window.orderBy(F.col("rate_to_usd").asc())
    return econ.withColumn("currency_rank", F.rank().over(window))


@dp.materialized_view(
    name="kpi_top_tourism_destinations",
    comment="Top 20 countries by most recent tourist arrivals figure",
    table_properties={"quality": "gold"},
)
def kpi_top_tourism_destinations():
    fact = spark.read.table("fact_tourism_arrivals")
    latest_year = fact.agg(F.max("obs_year")).collect()[0][0]
    return (
        fact.filter(F.col("obs_year") == latest_year)
        .orderBy(F.col("tourist_arrivals").desc())
        .limit(20)
    )
