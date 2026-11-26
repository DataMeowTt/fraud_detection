{# The batch day being built, as a SQL date literal #}
{% macro bd() -%}
  date '{{ var("batch_date") }}'
{%- endmacro %}

{# pre-hook of the incremental marts: drop the batch day's rows so the run re-inserts them (idempotent) #}
{% macro delete_batch_date() -%}
  {%- if var("batch_date") is none -%}
    {{ exceptions.raise_compiler_error("--vars '{batch_date: YYYY-MM-DD}' is required") }}
  {%- endif -%}
  {%- set existing = adapter.get_relation(this.database, this.schema, this.identifier) if execute else none -%}
  {%- if existing is not none -%}
    delete from {{ this }} where batch_date = {{ bd() }}
  {%- else -%}
    select 1
  {%- endif -%}
{%- endmacro %}

{# rows of a Silver table for the batch day #}
{% macro silver_day(name) -%}
  (select * from {{ source('silver', name) }} where batch_date = {{ bd() }})
{%- endmacro %}

{# a / b as double, NULL when b = 0 #}
{% macro ratio(a, b) -%}
  cast({{ a }} as double) / nullif({{ b }}, 0)
{%- endmacro %}
