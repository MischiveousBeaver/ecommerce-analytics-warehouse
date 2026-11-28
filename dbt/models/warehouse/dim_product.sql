-- Type 1 product dimension with English category, category group and a size band.
with products as (
    select * from {{ ref('stg_products') }}
),

named as (
    select
        products.*,
        coalesce(translation.category_name_en, products.category_name_pt, 'unknown') as category_name_en
    from products
    left join {{ ref('stg_category_translation') }} as translation using (category_name_pt)
)

select
    {{ surrogate_key(['named.product_id']) }} as product_key,
    named.product_id,
    named.category_name_pt,
    named.category_name_en,
    coalesce(groups.category_group, 'Unknown')  as category_group,
    named.name_length,
    named.description_length,
    named.photos_qty,
    named.weight_g,
    named.length_cm,
    named.height_cm,
    named.width_cm,
    named.length_cm * named.height_cm * named.width_cm as volume_cm3,
    case
        when named.weight_g is null then 'unknown'
        when named.weight_g < 500 then 'small (<0.5 kg)'
        when named.weight_g < 5000 then 'medium (0.5-5 kg)'
        when named.weight_g < 20000 then 'large (5-20 kg)'
        else 'extra large (20+ kg)'
    end as size_band,
    named.first_seen_date
from named
left join {{ ref('category_groups') }} as groups on groups.category_name_en = named.category_name_en
