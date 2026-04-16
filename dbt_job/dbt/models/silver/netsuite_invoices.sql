{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

SELECT
    invoices.customer_id AS customerId,
    customers.entityid AS customerName,
    invoices.id AS id,
    invoices.links AS links,
    CAST(invoices.total AS FLOAT) AS total,
    {{ convert_mdy_slash('invoices.trandate') }} AS tranDate,
    invoices.tranid AS tranId,
    invoices.type AS type,
    invoices.type_name AS typeName,
    invoices.memo AS memo,
    {{ convert_yyyymmddhhmmss('invoices.duedate') }} AS dueDate,
    invoices.custbody_ss_external_id AS custbodySsExternalId
FROM {{ source('bronze', 'netsuite_invoices') }} invoices
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON customers.id = invoices.customer_id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('invoices.trandate') }} >= (
    SELECT COALESCE(MAX(tranDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}