{#
    flatten_hourly(relation, fields)

    Raw rows hold one API response per city per day; the hourly values sit in parallel
    JSON arrays (hourly.time, hourly.pm2_5, ...). This macro turns each raw row into
    24 rows, one per hour, with one column per field.

    The SQL differs per warehouse, so dbt picks the right version with adapter.dispatch:
      Snowflake: LATERAL FLATTEN over hourly.time, then pick the same index from each array
      DuckDB:    cast each JSON array to a list and unnest them side by side
#}

{% macro flatten_hourly(relation, fields) %}
    {{ return(adapter.dispatch('flatten_hourly', 'aq')(relation, fields)) }}
{% endmacro %}


{% macro snowflake__flatten_hourly(relation, fields) %}
    select
        src.city_id,
        src.data_date,
        src.loaded_at,
        src.payload:utc_offset_seconds::integer as utc_offset_seconds,
        to_timestamp_ntz(hour_time.value::varchar, 'YYYY-MM-DD"T"HH24:MI') as hour_ts_ist,
        {%- for field in fields %}
        src.payload:hourly:{{ field }}[hour_time.index]::float as {{ field }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ relation }} as src,
        lateral flatten(input => src.payload:hourly:time) as hour_time
{% endmacro %}


{% macro duckdb__flatten_hourly(relation, fields) %}
    select
        city_id,
        data_date,
        loaded_at,
        utc_offset_seconds,
        strptime(hour_time, '%Y-%m-%dT%H:%M') as hour_ts_ist,
        {{ fields | join(', ') }}
    from (
        select
            city_id,
            data_date,
            loaded_at,
            cast(payload ->> '$.utc_offset_seconds' as integer) as utc_offset_seconds,
            -- several unnest() calls in one select walk their lists side by side
            unnest(cast(payload -> '$.hourly.time' as varchar[])) as hour_time,
            {%- for field in fields %}
            unnest(cast(payload -> '$.hourly.{{ field }}' as double[])) as {{ field }}{{ "," if not loop.last }}
            {%- endfor %}
        from {{ relation }}
    ) as unnested
{% endmacro %}


{% macro default__flatten_hourly(relation, fields) %}
    {{ exceptions.raise_compiler_error("flatten_hourly is only written for Snowflake and DuckDB, not " ~ adapter.type()) }}
{% endmacro %}
