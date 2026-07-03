from databricks.sdk.runtime import spark

from common.config import bronze_table, silver_table, gold_table
from common.logging_utils import get_logger

logger = get_logger("validate")

BRONZE_TABLES = ["bronze_countries", "bronze_weather", "bronze_exchange_rates", "bronze_world_bank"]
SILVER_TABLES = ["dim_country", "dim_exchange_rate", "silver_weather", "silver_world_bank"]
GOLD_TABLES = [
    "dim_country_gold", "dim_currency_gold", "dim_date_gold",
    "fact_country_weather", "fact_tourism_arrivals", "fact_country_economics",
    "kpi_region_tourism_summary", "kpi_climate_by_region",
    "kpi_currency_strength_ranking", "kpi_top_tourism_destinations",
]


class ValidationError(Exception):
    pass


def check_row_counts() -> None:
    for table in BRONZE_TABLES:
        count = spark.read.table(bronze_table(table)).count()
        logger.info("%s: %s rows", bronze_table(table), count)
        if count == 0:
            raise ValidationError(f"{table} is empty")

    for table in SILVER_TABLES:
        count = spark.read.table(silver_table(table)).count()
        logger.info("%s: %s rows", silver_table(table), count)
        if count == 0:
            raise ValidationError(f"{table} is empty")

    for table in GOLD_TABLES:
        count = spark.read.table(gold_table(table)).count()
        logger.info("%s: %s rows", gold_table(table), count)
        if count == 0:
            raise ValidationError(f"{table} is empty")


def check_referential_integrity() -> None:
    countries = spark.read.table(gold_table("dim_country_gold"))
    facts = spark.read.table(gold_table("fact_tourism_arrivals"))

    orphaned = (
        facts.select("country_code_iso3").distinct()
        .join(countries.select("country_code_iso3"), "country_code_iso3", "left_anti")
    )
    orphan_count = orphaned.count()
    if orphan_count > 0:
        raise ValidationError(f"Found {orphan_count} orphaned rows in fact_tourism_arrivals")
    logger.info("Referential integrity check passed for fact_tourism_arrivals")


def check_scd2_history() -> None:
    dim = spark.read.table(silver_table("dim_exchange_rate"))
    open_records = dim.filter("__END_AT IS NULL").count()
    total_currencies = dim.select("currency_code").distinct().count()
    logger.info("SCD2 open records: %s, distinct currencies: %s", open_records, total_currencies)
    if open_records < total_currencies:
        raise ValidationError("SCD2 dim_exchange_rate has missing current records")


def run() -> None:
    check_row_counts()
    check_referential_integrity()
    check_scd2_history()
    logger.info("All validation checks passed")


if __name__ == "__main__":
    run()
