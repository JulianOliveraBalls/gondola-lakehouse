{#
    Approximate distance in kilometres between two points given in decimal degrees.
    Trade-off: an equirectangular approximation instead of haversine. It is off by well
    under 1 % at the tens of kilometres it is used for, and reads as plain arithmetic.
#}
{% macro distance_km(lat1, lon1, lat2, lon2) -%}
    111.2 * sqrt(
        power({{ lat1 }} - {{ lat2 }}, 2)
        + power(({{ lon1 }} - {{ lon2 }}) * cos(radians({{ lat1 }})), 2)
    )
{%- endmacro %}
