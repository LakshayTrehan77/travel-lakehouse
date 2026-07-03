from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from common.logging_utils import get_logger

logger = get_logger("delta_utils")


def with_audit_columns(df: DataFrame, source_name: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_name))
        .withColumn("_ingestion_date", F.current_date())
    )


def table_exists(spark: SparkSession, full_table_name: str) -> bool:
    catalog, schema, table = full_table_name.split(".")
    return (
        spark.sql(f"SHOW TABLES IN {catalog}.{schema}")
        .filter(F.col("tableName") == table)
        .count()
        > 0
    )


def merge_upsert(spark: SparkSession, df: DataFrame, target_table: str, merge_keys: list,
                  when_matched_update: bool = True) -> None:
    if not table_exists(spark, target_table):
        df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        logger.info("Created target table %s with initial load of %s rows", target_table, df.count())
        return

    target = DeltaTable.forName(spark, target_table)
    merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in merge_keys])

    builder = target.alias("target").merge(df.alias("source"), merge_condition)
    if when_matched_update:
        builder = builder.whenMatchedUpdateAll()
    merged = builder.whenNotMatchedInsertAll().execute()
    logger.info("MERGE complete into %s", target_table)


def optimize_table(spark: SparkSession, table_name: str, zorder_columns: list = None) -> None:
    if zorder_columns:
        cols = ", ".join(zorder_columns)
        spark.sql(f"OPTIMIZE {table_name} ZORDER BY ({cols})")
        logger.info("OPTIMIZE + ZORDER(%s) complete for %s", cols, table_name)
    else:
        spark.sql(f"OPTIMIZE {table_name}")
        logger.info("OPTIMIZE complete for %s", table_name)


def vacuum_table(spark: SparkSession, table_name: str, retain_hours: int = 168) -> None:
    spark.sql(f"VACUUM {table_name} RETAIN {retain_hours} HOURS")
    logger.info("VACUUM complete for %s (retain=%sh)", table_name, retain_hours)


def enable_schema_evolution(spark: SparkSession) -> None:
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
