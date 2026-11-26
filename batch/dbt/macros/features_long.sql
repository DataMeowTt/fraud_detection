{# One row per (transaction, ML feature) of `rel`: columns feature, value (double, NULL = missing) #}
{% macro features_long(rel) -%}
  {%- set feats = var('ml_features') -%}
  select u.feature, u.value
  from {{ rel }} f
  cross join unnest(
    array[{% for x in feats %}'{{ x }}'{{ ", " if not loop.last }}{% endfor %}],
    array[{% for x in feats %}cast({{ x }} as double){{ ", " if not loop.last }}{% endfor %}]
  ) as u(feature, value)
{%- endmacro %}
