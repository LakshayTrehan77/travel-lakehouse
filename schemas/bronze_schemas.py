from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType,
    ArrayType, TimestampType, DateType, MapType,
)

COUNTRY_SCHEMA = StructType([
<<<<<<< HEAD
    StructField("name", MapType(StringType(), StringType()), True),
    StructField("cca2", StringType(), True),
    StructField("cca3", StringType(), True),
    StructField("capital", ArrayType(StringType()), True),
    StructField("region", StringType(), True),
    StructField("subregion", StringType(), True),
    StructField("population", LongType(), True),
    StructField("area", DoubleType(), True),
    StructField("currencies", MapType(StringType(), MapType(StringType(), StringType())), True),
    StructField("latlng", ArrayType(DoubleType()), True),
    StructField("flag", StringType(), True),
    StructField("timezones", ArrayType(StringType()), True),
=======
    StructField("id", StringType(), True),
    StructField("iso2Code", StringType(), True),
    StructField("name", StringType(), True),
    StructField("region", StructType([
        StructField("id", StringType(), True),
        StructField("iso2code", StringType(), True),
        StructField("value", StringType(), True),
    ]), True),
    StructField("incomeLevel", StructType([
        StructField("id", StringType(), True),
        StructField("value", StringType(), True),
    ]), True),
    StructField("lendingType", StructType([
        StructField("id", StringType(), True),
        StructField("value", StringType(), True),
    ]), True),
    StructField("capitalCity", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("latitude", StringType(), True),
>>>>>>> 7956b4c (config changes)
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_system", StringType(), True),
    StructField("_ingestion_date", DateType(), True),
])

WEATHER_SCHEMA = StructType([
    StructField("country_code", StringType(), True),
    StructField("city", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
<<<<<<< HEAD
    StructField("current", StructType([
        StructField("time", StringType(), True),
        StructField("temperature_2m", DoubleType(), True),
        StructField("relative_humidity_2m", DoubleType(), True),
        StructField("wind_speed_10m", DoubleType(), True),
        StructField("weather_code", LongType(), True),
    ]), True),
    StructField("timezone", StringType(), True),
=======
    StructField("timezone", StringType(), True),
    StructField("daily", StructType([
        StructField("time", ArrayType(StringType()), True),
        StructField("temperature_2m_max", ArrayType(DoubleType()), True),
        StructField("temperature_2m_min", ArrayType(DoubleType()), True),
        StructField("temperature_2m_mean", ArrayType(DoubleType()), True),
        StructField("precipitation_sum", ArrayType(DoubleType()), True),
        StructField("windspeed_10m_max", ArrayType(DoubleType()), True),
    ]), True),
>>>>>>> 7956b4c (config changes)
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_system", StringType(), True),
    StructField("_ingestion_date", DateType(), True),
])

EXCHANGE_RATE_SCHEMA = StructType([
<<<<<<< HEAD
    StructField("base_code", StringType(), True),
    StructField("rates", MapType(StringType(), DoubleType()), True),
    StructField("time_last_update_utc", StringType(), True),
=======
    StructField("base_currency", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True),
    StructField("rates", MapType(StringType(), MapType(StringType(), DoubleType())), True),
>>>>>>> 7956b4c (config changes)
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_system", StringType(), True),
    StructField("_ingestion_date", DateType(), True),
])

WORLD_BANK_SCHEMA = StructType([
    StructField("indicator", MapType(StringType(), StringType()), True),
    StructField("country", MapType(StringType(), StringType()), True),
    StructField("countryiso3code", StringType(), True),
    StructField("date", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("obs_status", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_system", StringType(), True),
    StructField("_ingestion_date", DateType(), True),
])
