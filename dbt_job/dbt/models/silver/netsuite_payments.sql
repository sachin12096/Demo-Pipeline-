{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    payments.customer_id AS customerId,
    customers.entityid AS customerName,
    payments.id AS id,
    payments.links AS links,
    CAST(payments.total AS FLOAT) AS total,
    {{ convert_mdy_slash('payments.trandate') }} AS tranDate,
    payments.tranid AS tranId,
    payments.type AS type,
    payments.type_name AS typeName,
    payments.memo AS memo
FROM {{ source('bronze', 'netsuite_payments') }} payments
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON payments.customer_id = customers.id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('payments.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}