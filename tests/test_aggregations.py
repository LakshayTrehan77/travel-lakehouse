import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("gold-aggregation-tests")
        .getOrCreate()
    )


def test_region_tourism_summary_aggregation(spark):
    fact = spark.createDataFrame([
        {"region": "Europe", "obs_year": 2024, "tourist_arrivals": 1000.0, "country_code_iso3": "FRA"},
        {"region": "Europe", "obs_year": 2024, "tourist_arrivals": 2000.0, "country_code_iso3": "DEU"},
        {"region": "Asia", "obs_year": 2024, "tourist_arrivals": 500.0, "country_code_iso3": "IND"},
    ])

    summary = (
        fact.groupBy("region")
        .agg(
            F.sum("tourist_arrivals").alias("total_arrivals"),
            F.count("country_code_iso3").alias("country_count"),
        )
        .collect()
    )

    europe = [r for r in summary if r["region"] == "Europe"][0]
    assert europe["total_arrivals"] == 3000.0
    assert europe["country_count"] == 2


def test_currency_strength_ranking_orders_ascending(spark):
    econ = spark.createDataFrame([
        {"country_code_iso3": "KWT", "rate_to_usd": 0.31},
        {"country_code_iso3": "USA", "rate_to_usd": 1.0},
        {"country_code_iso3": "JPN", "rate_to_usd": 157.0},
    ])

    window = Window.orderBy(F.col("rate_to_usd").asc())
    ranked = econ.withColumn("currency_rank", F.rank().over(window)).orderBy("currency_rank").collect()

    assert ranked[0]["country_code_iso3"] == "KWT"
    assert ranked[-1]["country_code_iso3"] == "JPN"


def test_top_destinations_limit(spark):
    rows = [{"country_code_iso3": f"C{i}", "tourist_arrivals": float(i)} for i in range(30)]
    fact = spark.createDataFrame(rows)

    top = fact.orderBy(F.col("tourist_arrivals").desc()).limit(20)
    assert top.count() == 20
    assert top.collect()[0]["tourist_arrivals"] == 29.0
