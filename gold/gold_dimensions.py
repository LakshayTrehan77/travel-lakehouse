from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="dim_country_gold",
    comment="Conformed country dimension for reporting",
    table_properties={"quality": "gold"},
)
def dim_country_gold():
    return (
        spark.read.table("dim_country")
        .select(
            "country_code_iso3",
            "country_code",
            "country_name",
<<<<<<< HEAD
            "official_name",
            "capital_city",
            "region",
            "subregion",
            "population",
            "area_sq_km",
=======
            "capital_city",
            "region",
            "income_level",
            "lending_type",
>>>>>>> 7956b4c (config changes)
            "currency_code",
            "currency_name",
            "latitude",
            "longitude",
        )
    )


@dp.table(
    name="dim_currency_gold",
    comment="SCD Type 2 currency exchange rate dimension with validity windows",
    table_properties={"quality": "gold"},
)
def dim_currency_gold():
    return spark.read.table("dim_exchange_rate")


@dp.table(
    name="dim_date_gold",
    comment="Standard calendar date dimension derived from World Bank observation years",
    table_properties={"quality": "gold"},
)
def dim_date_gold():
    years = spark.read.table("silver_world_bank").select("obs_year").distinct()
    return (
        years
        .withColumn("date_key", F.col("obs_year"))
        .withColumn("decade", (F.col("obs_year") / F.lit(10)).cast("int") * 10)
        .filter(F.col("obs_year").isNotNull())
    )
