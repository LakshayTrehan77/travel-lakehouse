from databricks.sdk.runtime import spark

from common.config import gold_table, silver_table
from common.delta_utils import optimize_table, vacuum_table
from common.logging_utils import get_logger

logger = get_logger("optimize")

ZORDER_PLAN = {
    silver_table("dim_country"): ["country_code_iso3"],
    silver_table("dim_exchange_rate"): ["currency_code"],
    gold_table("fact_country_weather"): ["country_code_iso3"],
    gold_table("fact_tourism_arrivals"): ["country_code_iso3", "obs_year"],
    gold_table("fact_country_economics"): ["country_code_iso3"],
}


def run() -> None:
    for table_name, zorder_cols in ZORDER_PLAN.items():
        optimize_table(spark, table_name, zorder_columns=zorder_cols)

    for table_name in ZORDER_PLAN:
        vacuum_table(spark, table_name, retain_hours=168)

    logger.info("Delta maintenance complete for %s tables", len(ZORDER_PLAN))


if __name__ == "__main__":
    run()
