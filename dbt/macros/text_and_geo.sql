{#- Olist spells the same city several ways ("sao paulo", "são paulo", " Sao Paulo").
    Lower-case, trim and strip Portuguese accents without needing the unaccent extension. -#}
{% macro normalize_text(column) -%}
    translate(lower(trim({{ column }})), 'áàâãäéèêëíìîïóòôõöúùûüçñ', 'aaaaaeeeeiiiiooooouuuucn')
{%- endmacro %}

{#- Great-circle distance in km between two points (haversine formula, Earth radius 6371 km). -#}
{% macro haversine_km(lat1, lng1, lat2, lng2) -%}
    2 * 6371 * asin(sqrt(
        power(sin(radians({{ lat2 }} - {{ lat1 }}) / 2), 2)
        + cos(radians({{ lat1 }})) * cos(radians({{ lat2 }})) * power(sin(radians({{ lng2 }} - {{ lng1 }}) / 2), 2)
    ))
{%- endmacro %}

{#- Whole and fractional days between two timestamps. -#}
{% macro days_between(start_ts, end_ts) -%}
    extract(epoch from ({{ end_ts }} - {{ start_ts }})) / 86400.0
{%- endmacro %}

{#- Number of whole months from one month start to another. -#}
{% macro months_between(start_month, end_month) -%}
    ((extract(year from {{ end_month }}) - extract(year from {{ start_month }})) * 12
     + extract(month from {{ end_month }}) - extract(month from {{ start_month }}))::int
{%- endmacro %}
