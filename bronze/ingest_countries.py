import json

<<<<<<< HEAD
from databricks.sdk.runtime import spark
=======
from databricks.sdk.runtime import dbutils
>>>>>>> 7956b4c (config changes)

from common.config import RAW_PATHS, api_setting
from common.http_client import get_json
from common.incremental_utils import get_run_date, should_run_daily_source, update_last_loaded_date
from common.logging_utils import get_logger

logger = get_logger("ingest_countries")

SOURCE_NAME = "countries"


def fetch_countries() -> list:
    base_url = api_setting("countries", "base_url")
<<<<<<< HEAD
    fields = api_setting("countries", "fields")
    url = f"{base_url}?fields={fields}"
    logger.info("Fetching country reference data from %s", url)
    data = get_json(url, timeout=30)
    if not isinstance(data, list):
        raise ValueError("Unexpected response shape from REST Countries API")
    logger.info("Fetched %s countries", len(data))
    return data


def write_raw_json(records: list, target_dir: str, run_date) -> str:
    dbutils = _get_dbutils()
    dbutils.fs.mkdirs(target_dir)

=======
    per_page = api_setting("countries", "per_page")
    url = f"{base_url}?format=json&per_page={per_page}"
    logger.info("Fetching country reference data from %s", url)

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

    non_aggregates = [r for r in all_records if r.get("capitalCity")]
    logger.info("Fetched %s country records (%s after dropping regional aggregates)",
                len(all_records), len(non_aggregates))
    return non_aggregates


def write_raw_json(records: list, target_dir: str, run_date) -> str:
    dbutils.fs.mkdirs(target_dir)
>>>>>>> 7956b4c (config changes)
    run_ts = run_date.strftime("%Y%m%d")
    file_path = f"{target_dir}/countries_{run_ts}.json"

    payload = "\n".join(json.dumps(record) for record in records)
    dbutils.fs.put(file_path, payload, overwrite=True)
    logger.info("Wrote %s records to %s", len(records), file_path)
    return file_path


<<<<<<< HEAD
def _get_dbutils():
    from databricks.sdk.runtime import dbutils
    return dbutils


=======
>>>>>>> 7956b4c (config changes)
def run() -> None:
    run_date = get_run_date()

    if not should_run_daily_source(SOURCE_NAME, run_date):
        return

    records = fetch_countries()
    if not records:
        logger.warning("No country records returned, skipping write")
        return

    write_raw_json(records, RAW_PATHS["countries"], run_date)
    update_last_loaded_date(SOURCE_NAME, run_date)


if __name__ == "__main__":
    run()
