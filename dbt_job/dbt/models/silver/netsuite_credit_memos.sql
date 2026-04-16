{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    credits.customer_id AS customerId,
    customers.entityid AS customerName,
    credits.id AS id,
    credits.links AS links,
    CAST(credits.total AS FLOAT) AS total,
    {{ convert_mdy_slash('credits.trandate') }} AS tranDate,
    credits.tranid AS tranId,
    credits.type AS type,
    credits.type_name AS typeName
FROM {{ source('bronze', 'netsuite_credit_memos') }} credits
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON credits.customer_id = customers.id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('credits.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}