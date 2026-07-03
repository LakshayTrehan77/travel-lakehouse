import json

from databricks.sdk.runtime import dbutils

from common.config import RAW_PATHS, api_setting, WORLD_BANK_INDICATOR
from common.http_client import get_json
<<<<<<< HEAD
from common.incremental_utils import get_run_date, get_last_loaded_date, update_last_loaded_date
=======
from common.incremental_utils import get_run_date, get_next_load_start_date, update_last_loaded_date
>>>>>>> 7956b4c (config changes)
from common.logging_utils import get_logger

logger = get_logger("ingest_world_bank")

SOURCE_NAME = "world_bank"


def build_date_range(run_date) -> str:
<<<<<<< HEAD
    last_loaded = get_last_loaded_date(SOURCE_NAME)

    if last_loaded >= run_date:
        return None

    start_year = last_loaded.year
    end_year = run_date.year
    return f"{start_year}:{end_year}"
=======
    start_date = get_next_load_start_date(SOURCE_NAME, run_date)

    if start_date > run_date:
        return None

    return f"{start_date.year}:{run_date.year}"
>>>>>>> 7956b4c (config changes)


def fetch_indicator_data(date_range: str) -> list:
    base_url = api_setting("world_bank", "base_url")
    per_page = api_setting("world_bank", "per_page")

    url = f"{base_url}/{WORLD_BANK_INDICATOR}?format=json&per_page={per_page}&date={date_range}"
    logger.info("Fetching World Bank indicator %s for date range %s", WORLD_BANK_INDICATOR, date_range)

    all_records = []
    page = 1
    total_pages = None

    while total_pages is None or page <= total_pages:
        paged_url = f"{url}&page={page}"
        payload = get_json(paged_url, timeout=30)

        if not isinstance(payload, list) or len(payload) < 2:
            logger.warning("Unexpected payload shape on page %s, stopping pagination", page)
            break

        metadata, records = payload[0], payload[1]
        total_pages = metadata.get("pages", page)
        if records:
            all_records.extend(records)

        logger.info("Fetched page %s/%s (%s records)", page, total_pages, len(records or []))
        page += 1

    logger.info("Fetched %s total World Bank observations", len(all_records))
    return all_records


def write_raw_json(records: list, target_dir: str, run_date) -> str:
    dbutils.fs.mkdirs(target_dir)
    run_ts = run_date.strftime("%Y%m%d")
    file_path = f"{target_dir}/world_bank_{run_ts}.json"
    payload = "\n".join(json.dumps(record) for record in records if record is not None)
    dbutils.fs.put(file_path, payload, overwrite=True)
    logger.info("Wrote %s World Bank records to %s", len(records), file_path)
    return file_path


def run() -> None:
    run_date = get_run_date()
    date_range = build_date_range(run_date)

    if date_range is None:
        logger.info("World Bank data already loaded through run_date=%s, skipping", run_date)
        return

    records = fetch_indicator_data(date_range)
    if not records:
        logger.warning("No World Bank records fetched, skipping write")
        return

    write_raw_json(records, RAW_PATHS["world_bank"], run_date)
    update_last_loaded_date(SOURCE_NAME, run_date)


if __name__ == "__main__":
    run()
