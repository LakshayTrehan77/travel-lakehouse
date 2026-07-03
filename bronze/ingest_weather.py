import json
import time

<<<<<<< HEAD
from databricks.sdk.runtime import spark, dbutils

from common.config import RAW_PATHS, api_setting
from common.http_client import get_json, ApiRequestError
from common.incremental_utils import get_run_date, should_run_daily_source, update_last_loaded_date
=======
from databricks.sdk.runtime import dbutils

from common.config import RAW_PATHS, api_setting, WEATHER_DAILY_PARAMS, WEATHER_TIMEZONE
from common.http_client import get_json, ApiRequestError
from common.incremental_utils import get_run_date, get_next_load_start_date, update_last_loaded_date
>>>>>>> 7956b4c (config changes)
from common.logging_utils import get_logger

logger = get_logger("ingest_weather")

SOURCE_NAME = "weather"
<<<<<<< HEAD
REQUEST_DELAY_SECONDS = 0.3
=======
REQUEST_DELAY_SECONDS = 0.2
>>>>>>> 7956b4c (config changes)


def latest_countries_file() -> str:
    files = dbutils.fs.ls(RAW_PATHS["countries"])
    json_files = sorted([f for f in files if f.name.endswith(".json")], key=lambda f: f.modificationTime)
    if not json_files:
        raise FileNotFoundError("No country reference files found. Run ingest_countries.py first.")
    return json_files[-1].path


def load_country_locations() -> list:
    path = latest_countries_file()
    raw_lines = dbutils.fs.head(path, 50_000_000).splitlines()
    locations = []
    for line in raw_lines:
        record = json.loads(line)
<<<<<<< HEAD
        capital_list = record.get("capital") or []
        latlng = record.get("latlng") or []
        if not capital_list or len(latlng) != 2:
            continue
        locations.append({
            "country_code": record.get("cca2"),
            "city": capital_list[0],
            "latitude": latlng[0],
            "longitude": latlng[1],
        })
    logger.info("Resolved %s country locations for weather lookup", len(locations))
    return locations


def fetch_weather_for_location(location: dict) -> dict:
    base_url = api_setting("weather", "base_url")
    params = api_setting("weather", "params")
    timeout = api_setting("weather", "timeout_seconds")
    url = f"{base_url}?latitude={location['latitude']}&longitude={location['longitude']}&{params}"
=======
        latitude = record.get("latitude")
        longitude = record.get("longitude")
        capital = record.get("capitalCity")
        if not capital or not latitude or not longitude:
            continue
        locations.append({
            "country_code": record.get("iso2Code"),
            "city": capital,
            "latitude": float(latitude),
            "longitude": float(longitude),
        })
    logger.info("Resolved %s country locations for weather backfill", len(locations))
    return locations


def build_date_range(run_date):
    start_date = get_next_load_start_date(SOURCE_NAME, run_date)

    if start_date > run_date:
        return None, None
    return start_date, run_date


def fetch_weather_for_location(location: dict, start_date, end_date) -> dict:
    base_url = api_setting("weather", "base_url")
    timeout = api_setting("weather", "timeout_seconds")
    url = (
        f"{base_url}?latitude={location['latitude']}&longitude={location['longitude']}"
        f"&start_date={start_date.isoformat()}&end_date={end_date.isoformat()}"
        f"&daily={WEATHER_DAILY_PARAMS}&timezone={WEATHER_TIMEZONE}"
    )
>>>>>>> 7956b4c (config changes)

    try:
        payload = get_json(url, timeout=timeout)
    except ApiRequestError:
        logger.error("Failed to fetch weather for %s (%s)", location["city"], location["country_code"])
        return None

    return {
        "country_code": location["country_code"],
        "city": location["city"],
        "latitude": location["latitude"],
        "longitude": location["longitude"],
<<<<<<< HEAD
        "current": payload.get("current"),
        "timezone": payload.get("timezone"),
=======
        "timezone": payload.get("timezone"),
        "daily": payload.get("daily"),
>>>>>>> 7956b4c (config changes)
    }


def write_raw_json(records: list, target_dir: str, run_date) -> str:
    dbutils.fs.mkdirs(target_dir)
    run_ts = run_date.strftime("%Y%m%d")
    file_path = f"{target_dir}/weather_{run_ts}.json"
    payload = "\n".join(json.dumps(record) for record in records)
    dbutils.fs.put(file_path, payload, overwrite=True)
    logger.info("Wrote %s weather records to %s", len(records), file_path)
    return file_path


def run() -> None:
    run_date = get_run_date()
<<<<<<< HEAD

    if not should_run_daily_source(SOURCE_NAME, run_date):
=======
    start_date, end_date = build_date_range(run_date)

    if start_date is None:
        logger.info("Weather already backfilled through run_date=%s, skipping", run_date)
>>>>>>> 7956b4c (config changes)
        return

    locations = load_country_locations()
    results = []
    for location in locations:
<<<<<<< HEAD
        record = fetch_weather_for_location(location)
=======
        record = fetch_weather_for_location(location, start_date, end_date)
>>>>>>> 7956b4c (config changes)
        if record:
            results.append(record)
        time.sleep(REQUEST_DELAY_SECONDS)

    if not results:
        logger.warning("No weather records fetched, skipping write")
        return

<<<<<<< HEAD
=======
    logger.info("Backfilled weather for %s locations, date range %s to %s", len(results), start_date, end_date)
>>>>>>> 7956b4c (config changes)
    write_raw_json(results, RAW_PATHS["weather"], run_date)
    update_last_loaded_date(SOURCE_NAME, run_date)


if __name__ == "__main__":
    run()
