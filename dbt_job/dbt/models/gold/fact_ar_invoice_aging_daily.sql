{{
  config(
    materialized='table'
  )
}}

WITH date_bounds AS (
    SELECT
        CAST('2024-01-01' AS date) AS startDate,
        current_date() AS endDate
),

numbers AS (
    SELECT
        ones.n
        + tens.n * 10
        + hundreds.n * 100
        + thousands.n * 1000 AS n
    FROM (
        VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)
    ) ones(n)
    CROSS JOIN (
        VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)
    ) tens(n)
    CROSS JOIN (
        VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)
    ) hundreds(n)
    CROSS JOIN (
        VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)
    ) thousands(n)
),

daily_snapshots AS (
    SELECT
        date_add(d.startDate, n.n) AS snapshotDate
    FROM date_bounds d
    INNER JOIN numbers n
        ON date_add(d.startDate, n.n) <= d.endDate
),

invoices AS (
    SELECT
        TRY_CAST(i.id AS string) AS invoiceId,
        TRY_CAST(i.tranId AS string) AS invoiceNumber,
        TRY_CAST(i.tranDate AS date) AS invoiceDate,
        TRY_CAST(i.dueDate AS date) AS dueDate,
        TRY_CAST(i.total AS decimal(18,2)) AS invoiceTotal,
        TRY_CAST(i.customerName AS string) AS customerName,
        i.customerId AS customerId
    FROM {{ source('silver', 'netsuite_invoices') }} i
    WHERE TRY_CAST(i.tranDate AS date) IS NOT NULL
      AND TRY_CAST(i.tranDate AS date) <= current_date()
),

deposit_signs AS (
    SELECT
        TRY_CAST(d.id AS string) AS depositId,
        CASE
            WHEN TRY_CAST(d.total AS decimal(18,2)) < 0 THEN -1
            ELSE 1
        END AS depositSign
    FROM {{ source('silver', 'netsuite_deposits') }} d
),

applied_links_grouped AS (
    SELECT
        TRY_CAST(l.invoiceId AS string) AS invoiceId,
        TRY_CAST(l.applyingTransactionId AS string) AS applyingTransactionId,
        TRY_CAST(l.applyingTransactionDate AS date) AS applyingTransactionDate,
        TRY_CAST(l.applyingTransactionTypeName AS string) AS applyingTransactionTypeName,
        MAX(TRY_CAST(l.amountAppliedToInvoice AS decimal(18,2))) AS amountAppliedToInvoice
    FROM {{ source('silver', 'netsuite_invoice_transaction_links') }} l
    WHERE l.applyingTransactionTypeName IN (
          'Payment',
          'Credit Memo',
          'Deposit',
          'Deposit Application',
          'Journal'
    )
      AND TRY_CAST(l.invoiceId AS string) IS NOT NULL
      AND TRY_CAST(l.applyingTransactionDate AS date) IS NOT NULL
      AND TRY_CAST(l.applyingTransactionDate AS date) <= current_date()
      AND l.linkType = 'Payment'
    GROUP BY
        TRY_CAST(l.invoiceId AS string),
        TRY_CAST(l.applyingTransactionId AS string),
        TRY_CAST(l.applyingTransactionDate AS date),
        TRY_CAST(l.applyingTransactionTypeName AS string),
        nextLine,
        discount
),

applied_links_adjusted AS (
    SELECT
        l.invoiceId,
        l.applyingTransactionId,
        l.applyingTransactionDate,
        l.applyingTransactionTypeName,
        CASE
            WHEN l.applyingTransactionTypeName = 'Deposit'
                THEN COALESCE(l.amountAppliedToInvoice, 0) * COALESCE(ds.depositSign, 1)
            ELSE COALESCE(l.amountAppliedToInvoice, 0)
        END AS adjustedAppliedAmount
    FROM applied_links_grouped l
    LEFT JOIN deposit_signs ds
        ON l.applyingTransactionTypeName = 'Deposit'
       AND l.applyingTransactionId = ds.depositId
),

invoice_daily_snapshots AS (
    SELECT
        d.snapshotDate,
        i.invoiceId,
        i.invoiceNumber,
        i.customerName,
        i.customerId,
        i.invoiceDate,
        i.dueDate,
        i.invoiceTotal
    FROM daily_snapshots d
    INNER JOIN invoices i
        ON i.invoiceDate <= d.snapshotDate
),

applied_by_invoice_day AS (
    SELECT
        d.snapshotDate,
        l.invoiceId,
        SUM(COALESCE(l.adjustedAppliedAmount, 0)) AS appliedAmountAsOfDate
    FROM daily_snapshots d
    INNER JOIN applied_links_adjusted l
        ON l.applyingTransactionDate <= d.snapshotDate
    GROUP BY
        d.snapshotDate,
        l.invoiceId
),

base_ar AS (
    SELECT
        s.snapshotDate,
        s.invoiceId,
        s.invoiceNumber,
        s.customerName,
        s.customerId,
        s.invoiceDate,
        s.dueDate,
        s.invoiceTotal,
        COALESCE(a.appliedAmountAsOfDate, 0) AS appliedAmountAsOfDate,
        s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0) AS rawOutstandingAmount,
        CASE
            WHEN s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0) < 0 THEN 0
            ELSE s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0)
        END AS outstandingAmount,
        datediff(s.snapshotDate, COALESCE(s.dueDate, s.invoiceDate)) AS agingDays,
        CASE
            WHEN s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0) > 0 THEN 1
            ELSE 0
        END AS isOpenFlag,
        CASE
            WHEN datediff(s.snapshotDate, COALESCE(s.dueDate, s.invoiceDate)) > 0
             AND (
                 CASE
                     WHEN s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0) < 0 THEN 0
                     ELSE s.invoiceTotal - COALESCE(a.appliedAmountAsOfDate, 0)
                 END
             ) > 0
            THEN 1
            ELSE 0
        END AS isPastDueFlag
    FROM invoice_daily_snapshots s
    LEFT JOIN applied_by_invoice_day a
        ON s.snapshotDate = a.snapshotDate
       AND s.invoiceId = a.invoiceId
),

final AS (
    SELECT
        b.snapshotDate,
        'Invoices' AS recordType,
        'Invoices' AS transactionType,
        b.invoiceId,
        b.invoiceId AS transactionId,
        b.invoiceNumber AS transactionNumber,
        b.invoiceDate AS transactionDate,
        b.dueDate,
        b.customerName,
        b.customerId,
        b.invoiceTotal AS transactionTotal,
        b.appliedAmountAsOfDate,
        b.rawOutstandingAmount,
        b.outstandingAmount AS amount,
        b.agingDays,
        CASE
            WHEN b.agingDays <= 0 THEN 'Current'
            WHEN b.agingDays BETWEEN 1 AND 30 THEN '1-30'
            WHEN b.agingDays BETWEEN 31 AND 60 THEN '31-60'
            WHEN b.agingDays BETWEEN 61 AND 90 THEN '61-90'
            ELSE '91+'
        END AS agingBucket,
        b.isOpenFlag,
        b.isPastDueFlag,
        CAST(NULL AS int) AS appliedStatus,

        COALESCE(ioa.opportunityId, 'UNASSIGNED') AS opportunityId,
        COALESCE(ioa.opportunityName, 'Unassigned') AS opportunityName,
        COALESCE(ioa.opportunityStage, 'Unassigned') AS opportunityStage,
        COALESCE(ioa.campaignId, 'UNASSIGNED') AS campaignId,
        COALESCE(ioa.campaignName, 'Unassigned') AS campaignName,
        COALESCE(ioa.advertiserId, 'UNASSIGNED') AS advertiserId,
        COALESCE(ioa.advertiserName, 'Unassigned') AS advertiserName,
        COALESCE(ioa.advertiserCountry, 'Unassigned') AS advertiserCountry,
        COALESCE(ioa.salesRepId, 'UNASSIGNED') AS salesRepId,
        COALESCE(ioa.salesRepName, 'Unassigned') AS salesRepName
    FROM base_ar b
    LEFT JOIN {{ ref('invoice_opportunity_attributes') }} ioa
        ON b.invoiceId = ioa.invoiceId
)

SELECT *
FROM final
WHERE amount > 0