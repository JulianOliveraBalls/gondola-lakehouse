{#
    Select the rows of a bronze source that belong to the current version of their day.
    ADR 0001 §3: the current version is the one written by the latest successful run of
    the day (stg_metadata__current_versions), not the newest folder on disk. Every staging
    view over bronze starts here, so the rule lives in one place.
#}
{% macro current_version_rows(source_relation) -%}
    select source_rows.*
    from {{ source_relation }} as source_rows
    inner join {{ ref('stg_metadata__current_versions') }} as current_versions
        on
            source_rows.date = current_versions.data_date
            and source_rows.version = current_versions.version
{%- endmacro %}
