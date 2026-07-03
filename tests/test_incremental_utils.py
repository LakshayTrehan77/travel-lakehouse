import textwrap
from datetime import date

import pytest

import common.incremental_utils as incremental_utils


@pytest.fixture
def temp_config(tmp_path, monkeypatch):
    config_path = tmp_path / "incremental_config.yaml"
    config_path.write_text(textwrap.dedent("""\
        # last_loaded is updated automatically by each bronze ingestion script
        simulated_today_date: ""
        backfill_start_date: "2026-01-01"
        last_loaded:
          countries: ""
          weather: ""
          exchange_rates: ""
          world_bank: ""
    """))
    monkeypatch.setattr(incremental_utils, "_CONFIG_PATH", str(config_path))
    return config_path


def test_get_run_date_defaults_to_today_when_empty(temp_config):
    assert incremental_utils.get_run_date() == date.today()


def test_get_run_date_uses_simulated_date_when_set(temp_config):
    temp_config.write_text(temp_config.read_text().replace(
        'simulated_today_date: ""', 'simulated_today_date: "2026-03-15"'
    ))
    assert incremental_utils.get_run_date() == date(2026, 3, 15)


def test_get_last_loaded_date_falls_back_to_backfill(temp_config):
    assert incremental_utils.get_last_loaded_date("weather") == date(2026, 1, 1)


def test_update_last_loaded_date_preserves_other_sources_and_comments(temp_config):
    incremental_utils.update_last_loaded_date("weather", date(2026, 3, 15))

    text = temp_config.read_text()
    assert 'weather: "2026-03-15"' in text
    assert 'countries: ""' in text
    assert "last_loaded is updated automatically" in text

    assert incremental_utils.get_last_loaded_date("weather") == date(2026, 3, 15)
    assert incremental_utils.get_last_loaded_date("countries") == date(2026, 1, 1)


<<<<<<< HEAD
=======
def test_get_next_load_start_date_uses_backfill_on_first_run(temp_config):
    assert incremental_utils.get_next_load_start_date("world_bank", date(2026, 6, 30)) == date(2026, 1, 1)


def test_get_next_load_start_date_advances_one_day_past_watermark(temp_config):
    incremental_utils.update_last_loaded_date("world_bank", date(2026, 6, 15))
    assert incremental_utils.get_next_load_start_date("world_bank", date(2026, 6, 30)) == date(2026, 6, 16)


>>>>>>> 7956b4c (config changes)
def test_should_run_daily_source_skips_when_already_loaded(temp_config):
    incremental_utils.update_last_loaded_date("exchange_rates", date(2026, 3, 15))

    assert incremental_utils.should_run_daily_source("exchange_rates", date(2026, 3, 15)) is False
    assert incremental_utils.should_run_daily_source("exchange_rates", date(2026, 3, 16)) is True
