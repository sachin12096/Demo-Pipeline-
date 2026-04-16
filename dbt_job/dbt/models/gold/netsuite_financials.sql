{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['gold', 'dashboard5', 'finance_core']
) }}


WITH
invoice AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'netsuite_invoice') }}
),

invoice_payment_mapping AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'netsuite_invoice_payment_mapping') }}
),

joined AS (
    SELECT
        DISTINCT
        i.custbodySsExternalId AS opportunityId,
        i.custbodyStcTotalAfterDiscount,
        i.id AS invoiceId,
        ipm.paymentId AS paymentId,
        CAST(COALESCE(ipm.paymentDate, i.createdDate) AS DATE) AS tranDate,
        ipm.amountAppliedToInvoice AS amountAppliedToInvoice,
        ROW_NUMBER() OVER (PARTITION BY i.id ORDER BY i.createdDate ASC) rn
    FROM invoice i
    LEFT JOIN invoice_payment_mapping ipm
        ON i.id = ipm.invoiceId
)
select
    tranDate,
    opportunityId,
    SUM(CASE
        WHEN rn = 1 THEN custbodyStcTotalAfterDiscount
        ELSE 0
    END) AS invoicedAmount,
    SUM(COALESCE(amountAppliedToInvoice, 0)) AS collectedAmount

FROM joined
GROUP BY ALL
;