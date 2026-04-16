{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['invoiceId', 'applyingTransactionId', 'previousDoc', 'nextDoc']
  )
}}

SELECT
    CAST(links.amount_applied_to_invoice AS FLOAT) AS amountAppliedToInvoice,
    {{ convert_mdy_slash('links.applying_transaction_date') }} AS applyingTransactionDate,
    links.applying_transaction_id AS applyingTransactionId,
    links.applying_transaction_number AS applyingTransactionNumber,
    CAST(links.applying_transaction_total AS FLOAT) AS applyingTransactionTotal,
    links.applying_transaction_type AS applyingTransactionType,
    links.applying_transaction_type_name AS applyingTransactionTypeName,
    links.customer_id AS customerId,
    customers.entityid AS customerName,
    links.discount AS discount,
    {{ convert_mdy_slash('links.invoice_date') }} AS invoiceDate,
    links.invoice_id AS invoiceId,
    links.invoice_number AS invoiceNumber,
    links.links AS links,
    links.linktype AS linkType,
    links.nextdoc AS nextDoc,
    links.nextline AS nextLine,
    links.previousdoc AS previousDoc,
    links.previousline AS previousLine
FROM {{ source('bronze', 'netsuite_invoice_transaction_links') }} links
LEFT JOIN {{ source('bronze', 'netsuite_customer') }} customers
    ON links.customer_id = customers.id

{% if is_incremental() %}
WHERE {{ convert_mdy_slash('links.applying_transaction_date') }} >= (
    SELECT COALESCE(MAX(applyingTransactionDate), DATE '1900-01-01')
    FROM {{ this }}
)
{% endif %}