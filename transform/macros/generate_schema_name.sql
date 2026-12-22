{#
    Use the configured schema as-is (staging, silver, gold, audit) instead of dbt's
    default "<target schema>_<custom schema>". There is a single local target, so the
    prefix would only add noise to every query.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
