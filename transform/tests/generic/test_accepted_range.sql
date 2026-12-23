{#
    Fail with one row per value of the column outside [min_value, max_value]. Nulls pass:
    use not_null for them.
#}
{% test accepted_range(model, column_name, min_value, max_value) %}

select *
from {{ model }}
where {{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }}

{% endtest %}
