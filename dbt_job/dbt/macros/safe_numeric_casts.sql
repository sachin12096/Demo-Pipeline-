{% macro to_bigint(col) %}
    CASE
        WHEN {{ col }} IS NULL OR TRIM({{ col }}) = '' THEN NULL
        ELSE CAST({{ col }} AS bigint)
    END
{% endmacro %}

{% macro to_float(col_name) %}
    CASE
        WHEN {{ col_name }} IS NULL OR TRIM({{ col_name }}) = '' THEN NULL
        ELSE CAST({{ col_name }} AS float)
    END
{% endmacro %}