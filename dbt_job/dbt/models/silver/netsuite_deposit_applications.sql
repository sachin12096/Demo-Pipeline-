{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    deposits.customer_id AS customerId,
    customers.entityid AS customerName,
    deposits.id AS id,
    deposits.links AS links,
    CAST(deposits.total AS FLOAT) AS total,
    {{ convert_mdy_slash('deposits.trandate') }} AS tranDate,
    deposits.tranid AS tranId,
    deposits.type AS type,
    deposits.type_name AS typeName
FROM {{ source('bronze', 'netsuite_deposit_applications') }} deposits
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON deposits.customer_id = customers.id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('deposits.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}