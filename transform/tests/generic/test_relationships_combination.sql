{#
    Fail with one row per combination of columns in the model that has no match in the
    parent relation. The built-in relationships test only takes one column, and the store
    key is three (retailer + banner + store).
#}
{% test relationships_combination(model, columns, to) %}

select
    {{ columns | join(', ') }},
    count(*) as row_count
-- With a where config dbt renders the model as an aliased subquery, which cannot take a
-- second alias: wrap it to name it.
from (select * from {{ model }}) as child
where not exists (
    select 1
    from {{ to }} as parent
    where
        {% for column in columns -%}
            child.{{ column }} = parent.{{ column }}
            {%- if not loop.last %} and {% endif %}
        {% endfor %}
)
group by {{ columns | join(', ') }}

{% endtest %}
