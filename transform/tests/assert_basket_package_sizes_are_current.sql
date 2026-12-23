{{ config(severity='warn') }}

-- Warn when the size of a basket product in the seeds differs from the consensus size the
-- retailers publish today. It can be a real package change, to confirm by hand and add to
-- basket_package_changes, or only a chain that stopped publishing: the index keeps the size
-- of the seeds until someone decides.
with package_sizes as (
    select
        ean,
        date '1900-01-01' as valid_from,
        package_quantity,
        package_unit
    from {{ ref('basket_products') }}
    union all
    select
        ean,
        valid_from,
        package_quantity,
        package_unit
    from {{ ref('basket_package_changes') }}
),

current_sizes as (
    select *
    from package_sizes
    where valid_from <= current_date
    qualify row_number() over (partition by ean order by valid_from desc) = 1
)

select
    current_sizes.ean,
    products.product_description,
    current_sizes.package_quantity as seed_quantity,
    current_sizes.package_unit as seed_unit,
    products.package_quantity as published_quantity,
    products.package_unit as published_unit,
    products.valid_from as published_since
from current_sizes
inner join {{ ref('dim_products') }} as products
    on current_sizes.ean = products.ean
where
    products.is_current
    -- Sizes of 1 or less mean the retailers do not know the size (see dim_products).
    and products.package_quantity > 1
    and (
        products.package_quantity != current_sizes.package_quantity
        or products.package_unit != current_sizes.package_unit
    )
