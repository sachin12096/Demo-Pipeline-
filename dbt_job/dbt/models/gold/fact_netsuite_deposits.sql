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
    'UNASSIGNED' as memo,
    customerName,
    customerId
FROM {{ source('silver', 'netsuite_deposits') }}

{% if is_incremental() %}
    WHERE TRY_CAST(trandate AS DATE) >= (
        SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
        FROM {{ this }}
    )
{% endif %}