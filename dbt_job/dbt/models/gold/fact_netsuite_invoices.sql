{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
      )
}}


SELECT
    id,
    tranDate,
    total as invoiceAmount,
    'Invoices' AS typeName,
    customerName,
    customerId
FROM {{ source('silver', 'netsuite_invoices') }}


{% if is_incremental() %}
    WHERE TRY_CAST(tranDate AS DATE) >= (
        SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
        FROM {{ this }}
    )
{% endif %}