COUNTRY_EXPECTATIONS = {
<<<<<<< HEAD
    "valid_cca3": "cca3 IS NOT NULL AND length(cca3) = 3",
    "valid_population": "population IS NULL OR population >= 0",
    "valid_area": "area IS NULL OR area > 0",
}

COUNTRY_DROP_EXPECTATIONS = {
    "cca3_not_null": "cca3 IS NOT NULL",
}

WEATHER_EXPECTATIONS = {
    "valid_temperature": "temperature_c IS NULL OR (temperature_c > -90 AND temperature_c < 60)",
    "valid_humidity": "humidity_pct IS NULL OR (humidity_pct >= 0 AND humidity_pct <= 100)",
=======
    "valid_country_code": "country_code_iso3 IS NOT NULL AND length(country_code_iso3) = 3",
    "valid_coordinates": "(latitude IS NULL AND longitude IS NULL) OR (latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)",
}

COUNTRY_DROP_EXPECTATIONS = {
    "country_code_not_null": "country_code_iso3 IS NOT NULL",
    "capital_city_not_null": "capital_city IS NOT NULL",
}

WEATHER_EXPECTATIONS = {
    "valid_temperature": "temperature_c_mean IS NULL OR (temperature_c_mean > -90 AND temperature_c_mean < 60)",
    "valid_precipitation": "precipitation_mm IS NULL OR precipitation_mm >= 0",
>>>>>>> 7956b4c (config changes)
}

WEATHER_DROP_EXPECTATIONS = {
    "country_code_not_null": "country_code IS NOT NULL",
<<<<<<< HEAD
=======
    "observation_date_not_null": "observation_date IS NOT NULL",
>>>>>>> 7956b4c (config changes)
}

EXCHANGE_RATE_EXPECTATIONS = {
    "positive_rate": "rate_to_usd IS NULL OR rate_to_usd > 0",
}

EXCHANGE_RATE_DROP_EXPECTATIONS = {
    "currency_code_not_null": "currency_code IS NOT NULL",
<<<<<<< HEAD
=======
    "rate_date_not_null": "rate_date IS NOT NULL",
>>>>>>> 7956b4c (config changes)
}

WORLD_BANK_EXPECTATIONS = {
    "valid_year": "obs_year >= 1990 AND obs_year <= 2100",
}

WORLD_BANK_DROP_EXPECTATIONS = {
    "country_iso3_not_null": "country_iso3 IS NOT NULL",
    "value_not_null": "indicator_value IS NOT NULL",
}
