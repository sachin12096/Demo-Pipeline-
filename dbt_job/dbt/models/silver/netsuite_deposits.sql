{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    id                 AS id,
    links              AS links,
    CAST(total AS FLOAT) AS total,
    {{ convert_mdy_slash('trandate') }} AS tranDate,
    tranid             AS tranId,
    type               AS type,
    type_name          AS typeName,
    'UNASSIGNED' AS customerId,
    'UNASSIGNED' AS customerName
FROM {{ source('bronze', 'netsuite_deposits') }}

{% if is_incremental() %}
    WHERE TRY_CAST(trandate AS DATE) >= (
        SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
        FROM {{ this }}
    )
{% endif %}