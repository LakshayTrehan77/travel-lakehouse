DIM_COUNTRY_SCD1_CONFIG = {
    "keys": ["country_code_iso3"],
    "sequence_by": "_ingested_at",
    "except_columns": ["_ingestion_date"],
    "stored_as_scd_type": 1,
}

DIM_EXCHANGE_RATE_SCD2_CONFIG = {
    "keys": ["currency_code"],
<<<<<<< HEAD
    "sequence_by": "rate_updated_at",
    "except_columns": ["_ingestion_date", "_ingested_at"],
=======
    "sequence_by": "rate_date",
    "except_columns": ["_ingestion_date", "_ingested_at", "base_currency"],
>>>>>>> 7956b4c (config changes)
    "stored_as_scd_type": 2,
    "track_history_columns": ["rate_to_usd"],
}
