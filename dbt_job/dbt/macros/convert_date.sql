{% macro convert_yyyymmdd(col_name) %}
    CASE
        WHEN {{ col_name }} IS NULL OR TRIM({{ col_name }}) = '' THEN NULL
        ELSE to_date({{ col_name }}, 'yyyyMMdd')
    END
{% endmacro %}

{% macro convert_mdy_slash(col_name) %}
  CASE
    WHEN {{ col_name }} IS NULL OR TRIM({{ col_name }}) = '' THEN NULL
    ELSE to_date({{ col_name }}, 'M/d/yyyy')
  END
{% endmacro %}

{% macro convert_yyyymmddhhmmss(col_name) %}

    {% set cleaned %}
        TRIM(
            regexp_replace(
                regexp_replace(
                    {{ col_name }},
                    'T', ' '
                ),
                '\\..*|\\+.*|Z$', ''
            )
        )
    {% endset %}

    CAST(
        COALESCE(
            try_to_timestamp({{ cleaned }}, 'M/d/yyyy H:m:s'),
            try_to_timestamp({{ cleaned }}, 'M/d/yy H:m:s'),
            try_to_timestamp({{ cleaned }}, 'M/d/yyyy'),
            try_to_timestamp({{ cleaned }}, 'M/d/yy'),
            try_to_timestamp({{ cleaned }}, 'yyyyMMddHHmmss'),
            try_to_timestamp({{ cleaned }}, 'yyyy-MM-dd H:m:s'),
            try_to_timestamp({{ cleaned }}, 'yyyy-MM-dd'),
            NULL
        )
        AS DATE
    )

{% endmacro %}