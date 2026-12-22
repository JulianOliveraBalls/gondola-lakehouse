{#
    Fail with one row per combination of columns that appears more than once.
    Written here instead of pulling dbt_utils for a single test.
#}
{% test unique_combination(model, columns) %}

select
    {{ columns | join(', ') }},
    count(*) as row_count
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
