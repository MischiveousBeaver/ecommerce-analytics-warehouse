-- Olist's translation file plus the 2 categories it misses (seed category_translation_patch).
select product_category_name as category_name_pt, product_category_name_english as category_name_en
from {{ source('olist', 'category_translation') }}

union all

select patch.product_category_name, patch.product_category_name_english
from {{ ref('category_translation_patch') }} as patch
where not exists (
    select 1
    from {{ source('olist', 'category_translation') }} as translation
    where translation.product_category_name = patch.product_category_name
)
