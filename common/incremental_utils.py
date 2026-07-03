import os
import re
<<<<<<< HEAD
from datetime import date, datetime
=======
from datetime import date, datetime, timedelta
>>>>>>> 7956b4c (config changes)

import yaml

from common.logging_utils import get_logger

logger = get_logger("incremental_utils")

_CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "configs")
_CONFIG_PATH = os.path.join(_CONFIG_DIR, "incremental_config.yaml")

_DATE_FORMAT = "%Y-%m-%d"


class IncrementalConfigError(Exception):
    pass


def _read_config() -> dict:
    with open(_CONFIG_PATH, "r") as f:
        config = yaml.safe_load(f) or {}

    config.setdefault("simulated_today_date", "")
    config.setdefault("backfill_start_date", "")
    config.setdefault("last_loaded", {})
    return config


def _parse_date(value: str) -> date:
    return datetime.strptime(value.strip(), _DATE_FORMAT).date()


def get_run_date() -> date:
    """Returns the simulated_today_date from the YAML config if set, otherwise the real current date."""
    config = _read_config()
    simulated = config.get("simulated_today_date") or ""

    if not str(simulated).strip():
        return date.today()

    try:
        run_date = _parse_date(str(simulated))
    except ValueError as exc:
        raise IncrementalConfigError(
            f"simulated_today_date '{simulated}' is not a valid YYYY-MM-DD date"
        ) from exc

    logger.info("Using simulated today date from config: %s", run_date)
    return run_date


def get_backfill_start_date() -> date:
    config = _read_config()
    backfill = config.get("backfill_start_date") or ""
    if not str(backfill).strip():
        raise IncrementalConfigError("backfill_start_date must be set in incremental_config.yaml")
    return _parse_date(str(backfill))


<<<<<<< HEAD
def get_last_loaded_date(source: str) -> date:
    """Returns the source's last_loaded_date, or backfill_start_date if the source has never run."""
=======
def get_watermark(source: str) -> "date | None":
    """Returns the raw last_loaded_date for a source, or None if it has never successfully run."""
>>>>>>> 7956b4c (config changes)
    config = _read_config()
    raw_value = (config.get("last_loaded") or {}).get(source) or ""

    if not str(raw_value).strip():
<<<<<<< HEAD
        backfill_date = get_backfill_start_date()
        logger.info("No last_loaded_date for source '%s', using backfill_start_date %s", source, backfill_date)
        return backfill_date
=======
        return None
>>>>>>> 7956b4c (config changes)

    return _parse_date(str(raw_value))


<<<<<<< HEAD
=======
def get_last_loaded_date(source: str) -> date:
    """Returns the source's watermark, or backfill_start_date if the source has never run."""
    watermark = get_watermark(source)
    if watermark is not None:
        return watermark

    backfill_date = get_backfill_start_date()
    logger.info("No last_loaded_date for source '%s', using backfill_start_date %s", source, backfill_date)
    return backfill_date


def get_next_load_start_date(source: str, run_date: date) -> date:
    """The first date not yet loaded for a source: backfill_start_date on first run, or watermark + 1 day after."""
    watermark = get_watermark(source)
    if watermark is None:
        return get_backfill_start_date()
    return watermark + timedelta(days=1)


>>>>>>> 7956b4c (config changes)
def update_last_loaded_date(source: str, run_date: date) -> None:
    """Rewrites only the target source's last_loaded_date line, preserving comments elsewhere in the file."""
    with open(_CONFIG_PATH, "r") as f:
        raw_text = f.read()

    pattern = re.compile(rf"^(\s*{re.escape(source)}\s*:\s*).*$", re.MULTILINE)
    replacement_value = run_date.strftime(_DATE_FORMAT)

    if not pattern.search(raw_text):
        raise IncrementalConfigError(f"Source '{source}' not found under last_loaded in incremental_config.yaml")

    new_text = pattern.sub(rf'\g<1>"{replacement_value}"', raw_text, count=1)

    with open(_CONFIG_PATH, "w") as f:
        f.write(new_text)

    logger.info("Updated last_loaded.%s to %s", source, replacement_value)


def should_run_daily_source(source: str, run_date: date) -> bool:
<<<<<<< HEAD
    """Daily snapshot sources (weather, exchange rates) only need to load once per run_date."""
    last_loaded = get_last_loaded_date(source)
    if last_loaded >= run_date:
        logger.info(
            "Source '%s' already loaded through %s (run_date=%s), skipping", source, last_loaded, run_date
=======
    """Daily snapshot sources (e.g. reference/dimension pulls) only need to load once per run_date."""
    next_start = get_next_load_start_date(source, run_date)
    if next_start > run_date:
        logger.info(
            "Source '%s' already loaded through %s (run_date=%s), skipping", source, next_start - timedelta(days=1), run_date
>>>>>>> 7956b4c (config changes)
        )
        return False
    return True
