{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    id,
    links,
    total,
    tranDate,
    tranId,
    type,
    typeName,
    memo,
    customerName,
    customerId
FROM {{ source('silver', 'netsuite_payments') }}

{% if is_incremental() %}
    WHERE tranDate >= (
        SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
        FROM {{ this }}
    )
{% endif %}