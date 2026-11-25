{#
    Fails for every group that does not have exactly `expected_rows` rows.
    Used to check that each city has 24 hourly rows for every day.
#}
{% test expect_rows_per_group(model, group_by_columns, expected_rows) %}

select
    {{ group_by_columns | join(', ') }},
    count(*) as row_count
from {{ model }}
group by {{ group_by_columns | join(', ') }}
having count(*) != {{ expected_rows }}

{% endtest %}
