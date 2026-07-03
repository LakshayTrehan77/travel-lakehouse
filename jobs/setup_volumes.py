from databricks.sdk.runtime import spark, dbutils

from common.config import CATALOG, BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, VOLUME_NAME, RAW_PATHS
from common.logging_utils import get_logger

logger = get_logger("setup_volumes")


def create_catalog_and_schemas() -> None:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
    for schema in (BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
        logger.info("Ensured schema %s.%s exists", CATALOG, schema)


def create_volume() -> None:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA}.{VOLUME_NAME}")
    logger.info("Ensured volume %s.%s.%s exists", CATALOG, BRONZE_SCHEMA, VOLUME_NAME)


def create_landing_folders() -> None:
    for name, path in RAW_PATHS.items():
        dbutils.fs.mkdirs(path)
        logger.info("Ensured landing folder %s (%s)", name, path)


def run() -> None:
    create_catalog_and_schemas()
    create_volume()
    create_landing_folders()
    logger.info("Environment setup complete for catalog %s", CATALOG)


if __name__ == "__main__":
    run()
