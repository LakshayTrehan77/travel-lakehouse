import json

from databricks.sdk.runtime import dbutils

from common.config import RAW_PATHS, api_setting, EXCHANGE_BASE_CURRENCY
from common.http_client import get_json
<<<<<<< HEAD
from common.incremental_utils import get_run_date, should_run_daily_source, update_last_loaded_date
=======
from common.incremental_utils import get_run_date, get_next_load_start_date, update_last_loaded_date
>>>>>>> 7956b4c (config changes)
from common.logging_utils import get_logger

logger = get_logger("ingest_exchange_rates")

SOURCE_NAME = "exchange_rates"


<<<<<<< HEAD
def fetch_exchange_rates() -> dict:
    base_url = api_setting("exchange_rates", "base_url")
    url = f"{base_url}/{EXCHANGE_BASE_CURRENCY}"
    logger.info("Fetching exchange rates from %s", url)
    payload = get_json(url, timeout=20)

    if payload.get("result") != "success":
        raise ValueError(f"Exchange rate API returned non-success payload: {payload.get('result')}")

    return {
        "base_code": payload.get("base_code"),
        "rates": payload.get("rates"),
        "time_last_update_utc": payload.get("time_last_update_utc"),
=======
def build_date_range(run_date):
    start_date = get_next_load_start_date(SOURCE_NAME, run_date)

    if start_date > run_date:
        return None, None
    return start_date, run_date


def fetch_exchange_rate_history(start_date, end_date) -> dict:
    base_url = api_setting("exchange_rates", "base_url")
    url = f"{base_url}/{start_date.isoformat()}..{end_date.isoformat()}?base={EXCHANGE_BASE_CURRENCY}"
    logger.info("Fetching exchange rate history from %s", url)
    payload = get_json(url, timeout=30)

    if "rates" not in payload:
        raise ValueError(f"Unexpected Frankfurter response shape: {list(payload.keys())}")

    return {
        "base_currency": payload.get("base"),
        "start_date": payload.get("start_date"),
        "end_date": payload.get("end_date"),
        "rates": payload.get("rates"),
>>>>>>> 7956b4c (config changes)
    }


def write_raw_json(record: dict, target_dir: str, run_date) -> str:
    dbutils.fs.mkdirs(target_dir)
    run_ts = run_date.strftime("%Y%m%d")
    file_path = f"{target_dir}/exchange_rates_{run_ts}.json"
    dbutils.fs.put(file_path, json.dumps(record), overwrite=True)
<<<<<<< HEAD
    logger.info("Wrote exchange rate snapshot to %s", file_path)
=======
    logger.info("Wrote exchange rate history (%s dates) to %s", len(record["rates"]), file_path)
>>>>>>> 7956b4c (config changes)
    return file_path


def run() -> None:
    run_date = get_run_date()
<<<<<<< HEAD

    if not should_run_daily_source(SOURCE_NAME, run_date):
        return

    record = fetch_exchange_rates()
=======
    start_date, end_date = build_date_range(run_date)

    if start_date is None:
        logger.info("Exchange rates already loaded through run_date=%s, skipping", run_date)
        return

    record = fetch_exchange_rate_history(start_date, end_date)
    if not record["rates"]:
        logger.warning("No exchange rate dates returned in range, skipping write")
        return

>>>>>>> 7956b4c (config changes)
    write_raw_json(record, RAW_PATHS["exchange_rates"], run_date)
    update_last_loaded_date(SOURCE_NAME, run_date)


if __name__ == "__main__":
    run()
