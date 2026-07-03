from pyspark import pipelines as dp
from pyspark.sql import functions as F

from common.config import RAW_PATHS


def _with_audit(df, source_name: str):
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_name))
        .withColumn("_ingestion_date", F.current_date())
    )


@dp.table(
    name="bronze_countries",
<<<<<<< HEAD
    comment="Raw country reference data from REST Countries API",
=======
    comment="Raw country reference data from the World Bank Country API",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "bronze"},
)
def bronze_countries():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{RAW_PATHS['countries']}/_schema")
        .load(RAW_PATHS["countries"])
    )
<<<<<<< HEAD
    return _with_audit(raw, "rest_countries_api")
=======
    return _with_audit(raw, "world_bank_country_api")
>>>>>>> 7956b4c (config changes)


@dp.table(
    name="bronze_weather",
<<<<<<< HEAD
    comment="Raw current weather observations by country capital from Open-Meteo",
=======
    comment="Raw daily historical weather observations by country capital from the Open-Meteo archive",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "bronze"},
)
def bronze_weather():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{RAW_PATHS['weather']}/_schema")
        .load(RAW_PATHS["weather"])
    )
<<<<<<< HEAD
    return _with_audit(raw, "open_meteo_api")
=======
    return _with_audit(raw, "open_meteo_archive_api")
>>>>>>> 7956b4c (config changes)


@dp.table(
    name="bronze_exchange_rates",
<<<<<<< HEAD
    comment="Raw daily currency exchange rate snapshots",
=======
    comment="Raw historical currency exchange rate time series from Frankfurter",
>>>>>>> 7956b4c (config changes)
    table_properties={"quality": "bronze"},
)
def bronze_exchange_rates():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{RAW_PATHS['exchange_rates']}/_schema")
        .load(RAW_PATHS["exchange_rates"])
    )
<<<<<<< HEAD
    return _with_audit(raw, "exchangerate_api")
=======
    return _with_audit(raw, "frankfurter_api")
>>>>>>> 7956b4c (config changes)


@dp.table(
    name="bronze_world_bank",
    comment="Raw World Bank international tourist arrivals indicator observations",
    table_properties={"quality": "bronze"},
)
def bronze_world_bank():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"{RAW_PATHS['world_bank']}/_schema")
        .load(RAW_PATHS["world_bank"])
    )
    return _with_audit(raw, "world_bank_api")
