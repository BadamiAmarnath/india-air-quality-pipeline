-- RAW layer in DuckDB (local runs and CI). Mirrors snowflake_raw.sql.
-- One row per source/city/day: the API response stays untouched in `payload`;
-- dbt staging models flatten the hourly arrays.

create schema if not exists raw;

create table if not exists raw.air_quality_hourly (
    city_id      varchar     not null,
    data_date    date        not null,
    payload      json        not null,   -- Open-Meteo response for that city and day
    source_file  varchar,                -- raw file the row came from
    extracted_at timestamptz,            -- when the API was called
    loaded_at    timestamptz not null    -- when this row was loaded (same for one load)
);

create table if not exists raw.weather_hourly (
    city_id      varchar     not null,
    data_date    date        not null,
    payload      json        not null,
    source_file  varchar,
    extracted_at timestamptz,
    loaded_at    timestamptz not null
);

create table if not exists raw.cities (
    city_id    varchar not null,
    city_name  varchar not null,
    state      varchar not null,
    region     varchar not null,
    latitude   double  not null,
    longitude  double  not null,
    is_coastal boolean not null,
    loaded_at  timestamptz not null
);
