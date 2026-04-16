{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    refunds.customer_id AS customerId,
    customers.entityid AS customerName,
    refunds.id AS id,
    refunds.links AS links,
    CAST(refunds.total AS FLOAT) AS total,
    {{ convert_mdy_slash('refunds.trandate') }} AS tranDate,
    refunds.tranid AS tranId,
    refunds.type AS type,
    refunds.type_name AS typeName,
    refunds.memo AS memo
FROM {{ source('bronze', 'netsuite_customer_refunds') }} refunds
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON refunds.customer_id = customers.id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('refunds.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}