{#
    Normalize a raw SEPA unit of measure into the key of the unit_mappings seed.
    Retailers spell the same unit many ways (GR, gr, gr., Gr); lowercasing, trimming and
    dropping a trailing dot collapses them, so the seed lists each unit once.
#}
{% macro unit_key(column) -%}
    rtrim(lower(trim({{ column }})), '.')
{%- endmacro %}
