-- RAW layer in Snowflake. Run by the loader on every load; every statement is idempotent.
-- The pipeline role owns the RAW schema (it has CREATE SCHEMA on the database).

create schema if not exists raw;

-- Each raw file holds one JSON document (our envelope around the API response).
create file format if not exists raw.json_ff
    type = json
    compression = auto
    strip_outer_array = false;

-- Internal stage = the raw landing zone in cloud storage. Files keep the local layout:
--   @raw.landing/air_quality/date=2026-11-24/delhi.json.gz
create stage if not exists raw.landing
    file_format = raw.json_ff
    comment = 'Raw Open-Meteo responses, one gzipped JSON file per source/city/day';

create table if not exists raw.air_quality_hourly (
    city_id      varchar       not null,
    data_date    date          not null,
    payload      variant       not null comment 'Open-Meteo response for that city and day',
    source_file  varchar                comment 'staged file the row came from',
    extracted_at timestamp_tz           comment 'when the API was called',
    loaded_at    timestamp_tz  not null comment 'when this row was loaded (same for one load)'
);

create table if not exists raw.weather_hourly (
    city_id      varchar       not null,
    data_date    date          not null,
    payload      variant       not null,
    source_file  varchar,
    extracted_at timestamp_tz,
    loaded_at    timestamp_tz  not null
);

create table if not exists raw.cities (
    city_id    varchar      not null,
    city_name  varchar      not null,
    state      varchar      not null,
    region     varchar      not null,
    latitude   float        not null,
    longitude  float        not null,
    is_coastal boolean      not null,
    loaded_at  timestamp_tz not null
);
