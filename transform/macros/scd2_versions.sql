{#
    Build SCD2 versions from a daily history: one row per key and run of consecutive
    observations with the same tracked values (gaps and islands).

    ADR 0002 §2, implementation adjustment: versions are derived from the history in
    bronze instead of dbt snapshots. valid_from is the first day the values were
    published, not the time of a run, and the table can be rebuilt from bronze at any time.

    A key that goes A -> B -> A gets three versions. valid_to is the day before the next
    version starts, null for the current one. last_seen_date tells a store or product that
    stopped publishing apart from one that is still there.

    Args:
        relation: Relation or CTE name with one row per key and day.
        key_columns: Columns that identify the entity.
        tracked_columns: Columns whose change opens a new version.
        date_column: Day of each observation.
#}
{% macro scd2_versions(relation, key_columns, tracked_columns, date_column) -%}
    {%- set keys = key_columns | join(', ') -%}
    {%- set tracked = tracked_columns | join(', ') -%}
    with flagged as (
        select
            {{ keys }},
            {{ tracked }},
            {{ date_column }},
            -- A struct compares all tracked values at once, nulls included.
            case
                when
                    lag(struct_pack({{ tracked }})) over (
                        partition by {{ keys }} order by {{ date_column }}
                    ) is not distinct from struct_pack({{ tracked }})
                    then 0
                else 1
            end as starts_version
        from {{ relation }}
    ),

    numbered as (
        select
            *,
            sum(starts_version) over (
                partition by {{ keys }}
                order by {{ date_column }}
                rows between unbounded preceding and current row
            ) as version_number
        from flagged
    ),

    versions as (
        select
            {{ keys }},
            {{ tracked }},
            min({{ date_column }}) as valid_from,
            max({{ date_column }}) as last_seen_date
        from numbered
        group by {{ keys }}, version_number, {{ tracked }}
    )

    select
        *,
        cast(
            lead(valid_from) over (partition by {{ keys }} order by valid_from)
            - interval 1 day as date
        ) as valid_to,
        lead(valid_from) over (partition by {{ keys }} order by valid_from) is null
            as is_current
    from versions
{%- endmacro %}
