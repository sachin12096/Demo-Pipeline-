{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    customerName,
    customerId,
    id,
    links,
    total,
    tranDate,
    tranId,
    type,
    typeName,
    'UNASSIGNED' as memo
FROM {{ source('silver', 'netsuite_credit_memos') }}

{% if is_incremental() %}
    WHERE TRY_CAST(tranDate AS DATE) >= (
        SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
        FROM {{ this }}
    )
{% endif %}