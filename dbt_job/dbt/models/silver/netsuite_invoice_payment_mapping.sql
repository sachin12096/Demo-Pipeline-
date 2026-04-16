{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
  )
}}

WITH source_data AS (
    SELECT
        CAST(payment_id AS STRING) AS paymentId,
        CAST(payment_number AS STRING) AS paymentNumber,
        {{ convert_yyyymmddhhmmss('payment_date') }} AS paymentDate,
        {{ to_float('payment_total') }} AS paymentTotal,
        CAST(customer_name AS STRING) AS customerName,
        CAST(invoice_id AS STRING) AS invoiceId,
        CAST(invoice_number AS STRING) AS invoiceNumber,
        {{ convert_yyyymmddhhmmss('invoice_date') }} AS invoiceDate,
        {{ to_float('amount_applied_to_invoice') }} AS amountAppliedToInvoice
    FROM {{ source('bronze','netsuite_invoice_payment_mapping') }}
)

SELECT * FROM source_data
