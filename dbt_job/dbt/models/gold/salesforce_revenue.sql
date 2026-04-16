{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
  )
}}

WITH
opportunity AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_opportunity') }}
),
product AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_product') }}
),
sales_rep AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_user') }}
),
advertiser AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'salesforce_account') }}
),
campaign AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'salesforce_campaign') }}
),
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
    o.id AS opportunityId,
    i.id AS invoiceId,
    ipm.paymentId AS paymentId,

    CAST(COALESCE(o.issueDateInternalFormat2C, o.calendarIssueDateC) AS DATE) AS invoiceDate,
    CAST(ipm.paymentDate AS DATE) AS paymentDate,

    DATEDIFF(COALESCE(ipm.paymentDate, current_date()), i.dueDate) AS daysOpen,

    c.name AS campaignName,
    adv.name AS advertiserName,
    adv.billingCountry AS advertiserCountry,
    sr.name AS salesRepName,

    i.custbodyStcTotalAfterDiscount AS invoiceAmount,
    ipm.amountAppliedToInvoice AS amountAppliedToInvoice,

    ROW_NUMBER() OVER (PARTITION BY i.id ORDER BY ipm.paymentDate DESC) AS rn
  FROM opportunity o
  LEFT JOIN advertiser adv ON adv.id = o.advertiserC
  LEFT JOIN sales_rep sr   ON sr.id = o.ownerId
  LEFT JOIN campaign c     ON c.id = o.campaignId
  INNER JOIN invoice i     ON i.custbodySsExternalId = o.id
  LEFT JOIN invoice_payment_mapping ipm ON i.id = ipm.invoiceId
),

fact AS (
  SELECT
    invoiceDate AS tranDate,
    'INVOICE' AS tranType,
    CAST(NULL AS INT) AS daysOpen,
    opportunityId,
    invoiceId,
    CAST(NULL AS STRING) AS paymentId,
    campaignName,
    advertiserName,
    advertiserCountry,
    salesRepName,
    invoiceAmount AS amount
  FROM joined
  WHERE rn = 1

  UNION ALL

  SELECT
    paymentDate AS tranDate,
    'PAYMENT' AS tranType,
    daysOpen,
    opportunityId,
    invoiceId,
    paymentId,
    campaignName,
    advertiserName,
    advertiserCountry,
    salesRepName,
    amountAppliedToInvoice AS amount
  FROM joined
  WHERE paymentDate IS NOT NULL
)

SELECT
  tranDate,
  tranType,
  daysOpen,
  opportunityId,
  invoiceId,
  paymentId,
  campaignName,
  advertiserName,
  advertiserCountry,
  salesRepName,
  SUM(amount) AS amount
FROM fact
GROUP BY
  tranDate, tranType, daysOpen, opportunityId, invoiceId, paymentId,
  campaignName, advertiserName, advertiserCountry, salesRepName;