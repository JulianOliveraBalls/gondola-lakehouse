{#
    True when two positive expressions differ by at most 2 %. Reference prices are rounded
    to cents and package sizes to grams, so an exact comparison would flag cheap products.
#}
{% macro is_close(actual, expected) -%}
    abs({{ actual }} / {{ expected }} - 1) <= 0.02
{%- endmacro %}
