{#
  Use the folder's custom schema as-is (STAGING, INTERMEDIATE, MARTS, SEEDS)
  instead of dbt's default "<target_schema>_<custom_schema>", so the schemas
  match the ones created by Terraform in Snowflake.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
