import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from silver.silver_transformations import clean_weather, explode_exchange_rates, latest_record_per_key


@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("silver-transform-tests")
        .getOrCreate()
    )


<<<<<<< HEAD
def test_clean_weather_flattens_current_struct(spark):
=======
def test_clean_weather_flattens_and_explodes_daily_arrays(spark):
>>>>>>> 7956b4c (config changes)
    raw = spark.createDataFrame([
        {
            "country_code": "IN",
            "city": "New Delhi",
            "latitude": 28.6,
            "longitude": 77.2,
<<<<<<< HEAD
            "current": {"time": "2026-07-01T12:00", "temperature_2m": 32.5,
                        "relative_humidity_2m": 45.0, "wind_speed_10m": 10.2, "weather_code": 1},
            "timezone": "Asia/Kolkata",
            "_ingested_at": "2026-07-01T12:05:00",
            "_ingestion_date": "2026-07-01",
        }
    ])

    result = clean_weather(raw).collect()[0]
    assert result["temperature_c"] == 32.5
    assert result["humidity_pct"] == 45.0
    assert result["country_code"] == "IN"


def test_clean_weather_drops_null_country_code(spark):
    raw = spark.createDataFrame([
        {"country_code": None, "city": "Nowhere", "latitude": 0.0, "longitude": 0.0,
         "current": {"time": "2026-07-01T12:00", "temperature_2m": 20.0,
                     "relative_humidity_2m": 50.0, "wind_speed_10m": 5.0, "weather_code": 0},
         "timezone": "UTC", "_ingested_at": "2026-07-01T12:05:00", "_ingestion_date": "2026-07-01"}
    ])

    assert clean_weather(raw).count() == 0


def test_explode_exchange_rates_produces_one_row_per_currency(spark):
    raw = spark.createDataFrame([
        {"base_code": "USD", "rates": {"EUR": 0.92, "GBP": 0.79},
         "time_last_update_utc": "Wed, 01 Jul 2026 00:00:01 +0000",
         "_ingested_at": "2026-07-01T00:05:00", "_ingestion_date": "2026-07-01"}
    ])

    result = explode_exchange_rates(raw)
    assert result.count() == 2
    codes = {row["currency_code"] for row in result.collect()}
    assert codes == {"EUR", "GBP"}
=======
            "timezone": "Asia/Kolkata",
            "daily": {
                "time": ["2026-06-28", "2026-06-29"],
                "temperature_2m_max": [38.5, 37.9],
                "temperature_2m_min": [27.1, 26.8],
                "temperature_2m_mean": [32.5, 32.1],
                "precipitation_sum": [0.0, 4.2],
                "windspeed_10m_max": [10.2, 12.4],
            },
            "_ingested_at": "2026-06-30T06:00:00",
            "_ingestion_date": "2026-06-30",
        }
    ])

    result = clean_weather(raw).orderBy("observation_date").collect()
    assert len(result) == 2
    assert result[0]["temperature_c_mean"] == 32.5
    assert result[1]["precipitation_mm"] == 4.2
    assert result[0]["country_code"] == "IN"


def test_clean_weather_drops_null_country_code(spark):
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType

    schema = StructType([
        StructField("country_code", StringType(), True),
        StructField("city", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("timezone", StringType(), True),
        StructField("daily", StructType([
            StructField("time", ArrayType(StringType()), True),
            StructField("temperature_2m_max", ArrayType(DoubleType()), True),
            StructField("temperature_2m_min", ArrayType(DoubleType()), True),
            StructField("temperature_2m_mean", ArrayType(DoubleType()), True),
            StructField("precipitation_sum", ArrayType(DoubleType()), True),
            StructField("windspeed_10m_max", ArrayType(DoubleType()), True),
        ]), True),
        StructField("_ingested_at", StringType(), True),
        StructField("_ingestion_date", StringType(), True),
    ])

    raw = spark.createDataFrame([
        {
            "country_code": None, "city": "Nowhere", "latitude": 0.0, "longitude": 0.0,
            "timezone": "UTC",
            "daily": {
                "time": ["2026-06-28"], "temperature_2m_max": [20.0], "temperature_2m_min": [10.0],
                "temperature_2m_mean": [15.0], "precipitation_sum": [0.0], "windspeed_10m_max": [5.0],
            },
            "_ingested_at": "2026-06-30T06:00:00", "_ingestion_date": "2026-06-30",
        }
    ], schema=schema)

    assert clean_weather(raw).count() == 0


def test_explode_exchange_rates_produces_one_row_per_currency_per_date(spark):
    raw = spark.createDataFrame([
        {
            "base_currency": "USD",
            "start_date": "2026-06-28",
            "end_date": "2026-06-29",
            "rates": {
                "2026-06-28": {"EUR": 0.92, "GBP": 0.79},
                "2026-06-29": {"EUR": 0.93, "GBP": 0.80},
            },
            "_ingested_at": "2026-06-30T00:05:00",
            "_ingestion_date": "2026-06-30",
        }
    ])

    result = explode_exchange_rates(raw)
    assert result.count() == 4
    eur_rows = result.filter(F.col("currency_code") == "EUR").orderBy("rate_date").collect()
    assert eur_rows[0]["rate_to_usd"] == 0.92
    assert eur_rows[1]["rate_to_usd"] == 0.93
>>>>>>> 7956b4c (config changes)


def test_latest_record_per_key_keeps_most_recent(spark):
    df = spark.createDataFrame([
        {"key": "A", "ts": "2026-07-01T00:00:00"},
        {"key": "A", "ts": "2026-07-02T00:00:00"},
        {"key": "B", "ts": "2026-07-01T00:00:00"},
    ]).withColumn("ts", F.to_timestamp("ts"))

    result = latest_record_per_key(df, ["key"], "ts").collect()
    assert len(result) == 2
    a_row = [r for r in result if r["key"] == "A"][0]
    assert str(a_row["ts"]).startswith("2026-07-02")
