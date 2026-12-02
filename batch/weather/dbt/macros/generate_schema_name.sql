{#
  By default dbt names the database "<default>_<custom>" (for example bronze_silver).
  Here a model's +schema is used as it is, so models land directly in the
  silver and gold databases created by clickhouse/init.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
