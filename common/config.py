import json
import os

_CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "configs")


def _load_json(filename: str) -> dict:
    with open(os.path.join(_CONFIG_DIR, filename), "r") as f:
        return json.load(f)


_pipeline_cfg = _load_json("pipeline_config.json")
_api_cfg = _load_json("api_config.json")

CATALOG = _pipeline_cfg["catalog"]
BRONZE_SCHEMA = _pipeline_cfg["schemas"]["bronze"]
SILVER_SCHEMA = _pipeline_cfg["schemas"]["silver"]
GOLD_SCHEMA = _pipeline_cfg["schemas"]["gold"]

VOLUME_NAME = _pipeline_cfg["volume"]["name"]
VOLUME_ROOT = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{VOLUME_NAME}"

RAW_PATHS = {
    "countries": f"{VOLUME_ROOT}/countries",
    "weather": f"{VOLUME_ROOT}/weather",
    "exchange_rates": f"{VOLUME_ROOT}/exchange_rates",
    "world_bank": f"{VOLUME_ROOT}/world_bank",
    "checkpoints": f"{VOLUME_ROOT}/_checkpoints",
}


def bronze_table(name: str) -> str:
    return f"{CATALOG}.{BRONZE_SCHEMA}.{name}"


def silver_table(name: str) -> str:
    return f"{CATALOG}.{SILVER_SCHEMA}.{name}"


def gold_table(name: str) -> str:
    return f"{CATALOG}.{GOLD_SCHEMA}.{name}"


def api_setting(source: str, key: str):
    return _api_cfg[source][key]


WORLD_BANK_INDICATOR = _api_cfg["world_bank"]["indicator"]
EXCHANGE_BASE_CURRENCY = _api_cfg["exchange_rates"]["base_currency"]
WEATHER_TIMEOUT_SECONDS = _api_cfg["weather"]["timeout_seconds"]
<<<<<<< HEAD
=======
WEATHER_DAILY_PARAMS = _api_cfg["weather"]["daily_params"]
WEATHER_TIMEZONE = _api_cfg["weather"]["timezone"]
>>>>>>> 7956b4c (config changes)
HTTP_MAX_RETRIES = _pipeline_cfg["http"]["max_retries"]
HTTP_BACKOFF_SECONDS = _pipeline_cfg["http"]["backoff_seconds"]
