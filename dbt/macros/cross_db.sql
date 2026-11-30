{# Small helpers where DuckDB (dev) and Snowflake (prod) syntax differ. #}

{# Parse Last.fm registration dates such as 'Aug 13, 2006' or 'May 4, 2006'. #}
{% macro parse_registered_date(col) -%}
    {%- if target.type == 'snowflake' -%}
        try_to_date({{ col }}, 'Mon DD, YYYY')
    {%- else -%}
        cast(try_strptime({{ col }}, '%b %d, %Y') as date)
    {%- endif -%}
{%- endmacro %}

{# Normalise a name for hashing: lower-case, trimmed, never null. #}
{% macro normalise_name(col) -%}
    lower(trim(coalesce({{ col }}, '')))
{%- endmacro %}
