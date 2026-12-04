{#-
  The twin's masks, as SQL expressions in the masked models (ADR 0004). They copy the
  Databricks column-mask functions in governance/databricks/vault.sql (ADR 0010) for a caller
  who isn't an engineer, so a masked value looks the same on both targets. Change both together.
-#}

{# Names, phone, street, postcode, city: *** (NULL stays NULL). #}
{% macro mask_text(column) -%}
    case when {{ column }} is null then null else '***' end
{%- endmacro %}

{# Email: the domain only, ***@example.com. #}
{% macro mask_email(column) -%}
    regexp_replace({{ column }}, '^[^@]+', '***')
{%- endmacro %}

{# IBAN: country code and last 4 characters, same length: ES******************0833. #}
{% macro mask_iban(column) -%}
    concat(left({{ column }}, 2), repeat('*', length({{ column }}) - 6), right({{ column }}, 4))
{%- endmacro %}

{# Date of birth: NULL. #}
{% macro mask_date(column) -%}
    cast(null as date)
{%- endmacro %}
