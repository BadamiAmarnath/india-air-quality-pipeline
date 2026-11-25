{# Day of the week as a number, Monday = 1 ... Sunday = 7, on every supported warehouse. #}

{% macro iso_day_of_week(date_expr) %}
    {{ return(adapter.dispatch('iso_day_of_week', 'aq')(date_expr)) }}
{% endmacro %}

{% macro snowflake__iso_day_of_week(date_expr) %}dayofweekiso({{ date_expr }}){% endmacro %}

{% macro duckdb__iso_day_of_week(date_expr) %}isodow({{ date_expr }}){% endmacro %}

{% macro default__iso_day_of_week(date_expr) %}extract(isodow from {{ date_expr }}){% endmacro %}
