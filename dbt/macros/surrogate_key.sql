{#- md5 of the business key: stable across runs, so facts keep pointing at the same row.
    NULL parts are written as a marker so ('a', null) and (null, 'a') never collide. -#}
{% macro surrogate_key(columns) -%}
    md5(concat_ws('|'
    {%- for column in columns -%}
        , coalesce(cast({{ column }} as text), '_null_')
    {%- endfor -%}
    ))
{%- endmacro %}

{#- Same, but NULL when the key is NULL (an order with no items has no seller). -#}
{% macro nullable_surrogate_key(column) -%}
    case when {{ column }} is not null then md5(concat_ws('|', cast({{ column }} as text))) end
{%- endmacro %}
