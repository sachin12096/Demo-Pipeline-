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

raw_payments AS (
    SELECT
        typeName AS transactionType,
        TRY_CAST(id AS string) AS transactionId,
        TRY_CAST(tranId AS string) AS transactionNumber,
        TRY_CAST(tranDate AS date) AS transactionDate,
        TRY_CAST(total AS decimal(18,2)) AS transactionTotal,
        TRY_CAST(customerName AS string) AS customerName,
        TRY_CAST(customerId AS string) AS customerId
    FROM {{ source('silver', 'netsuite_payments') }}
    WHERE TRY_CAST(tranDate AS date) IS NOT NULL
      AND TRY_CAST(tranDate AS date) <= current_date()
),

raw_credit_memos AS (
    SELECT
        typeName AS transactionType,
        TRY_CAST(id AS string) AS transactionId,
        TRY_CAST(tranId AS string) AS transactionNumber,
        TRY_CAST(tranDate AS date) AS transactionDate,
        TRY_CAST(total AS decimal(18,2)) AS transactionTotal,
        TRY_CAST(customerName AS string) AS customerName,
        TRY_CAST(customerId AS string) AS customerId
    FROM {{ source('silver', 'netsuite_credit_memos') }}
    WHERE TRY_CAST(tranDate AS date) IS NOT NULL
      AND TRY_CAST(tranDate AS date) <= current_date()
),

all_transactions AS (
    SELECT * FROM raw_payments
    UNION ALL
    SELECT * FROM raw_credit_memos
),

applied_links_grouped AS (
    SELECT
        TRY_CAST(l.invoiceId AS string) AS invoiceId,
        TRY_CAST(l.applyingTransactionId AS string) AS transactionId,
        TRY_CAST(l.applyingTransactionDate AS date) AS applyingTransactionDate,
        TRY_CAST(l.applyingTransactionTypeName AS string) AS transactionType,
        MAX(TRY_CAST(l.amountAppliedToInvoice AS decimal(18,2))) AS amountAppliedToInvoice
    FROM {{ source('silver', 'netsuite_invoice_transaction_links') }} l
    WHERE TRY_CAST(l.applyingTransactionDate AS date) IS NOT NULL
      AND TRY_CAST(l.applyingTransactionDate AS date) <= current_date()
      AND TRY_CAST(l.applyingTransactionId AS string) IS NOT NULL
      AND TRY_CAST(l.applyingTransactionTypeName AS string) IN (
          'Payment',
          'Credit Memo'
      )
      AND l.linkType = 'Payment'
    GROUP BY
        TRY_CAST(l.invoiceId AS string),
        TRY_CAST(l.applyingTransactionId AS string),
        TRY_CAST(l.applyingTransactionDate AS date),
        TRY_CAST(l.applyingTransactionTypeName AS string),
        nextLine,
        discount
),

links_adjusted AS (
    SELECT
        l.invoiceId,
        l.transactionId,
        l.applyingTransactionDate,
        l.transactionType,
        COALESCE(l.amountAppliedToInvoice, 0) AS appliedAmount
    FROM applied_links_grouped l
),

refund_links AS (
    SELECT
        TRY_CAST(nextTransactionId AS string) AS transactionId,
        TRY_CAST(nextTransactionTypeName AS string) AS transactionType,
        TRY_CAST(previousTransactionDate AS date) AS refundDate,
        TRY_CAST(linkAmount AS decimal(18,2)) AS refundAmount,
        TRY_CAST(previousTransactionId AS string) AS customerRefundId,
        TRY_CAST(previousTransactionNumber AS string) AS customerRefundNumber
    FROM {{ source('silver', 'netsuite_previous_transaction_line_links') }}
    WHERE TRY_CAST(previousTransactionType AS string) = 'CustRfnd'
      AND TRY_CAST(previousTransactionDate AS date) IS NOT NULL
      AND TRY_CAST(previousTransactionDate AS date) <= current_date()
      AND TRY_CAST(nextTransactionId AS string) IS NOT NULL
      AND TRY_CAST(nextTransactionTypeName AS string) IN ('Payment', 'Credit Memo')
),

transaction_daily_snapshots AS (
    SELECT
        d.snapshotDate,
        t.transactionType,
        t.transactionId,
        t.transactionNumber,
        t.transactionDate,
        t.transactionTotal,
        t.customerName,
        t.customerId
    FROM daily_snapshots d
    INNER JOIN all_transactions t
        ON t.transactionDate <= d.snapshotDate
),

applied_by_transaction_day AS (
    SELECT
        d.snapshotDate,
        l.transactionId,
        l.transactionType,
        SUM(COALESCE(l.appliedAmount, 0)) AS appliedAmountAsOfDate
    FROM daily_snapshots d
    INNER JOIN links_adjusted l
        ON l.applyingTransactionDate <= d.snapshotDate
    GROUP BY
        d.snapshotDate,
        l.transactionId,
        l.transactionType
),

refunded_by_transaction_day AS (
    SELECT
        d.snapshotDate,
        r.transactionId,
        r.transactionType,
        SUM(COALESCE(r.refundAmount, 0)) AS refundedAmountAsOfDate
    FROM daily_snapshots d
    INNER JOIN refund_links r
        ON r.refundDate <= d.snapshotDate
    GROUP BY
        d.snapshotDate,
        r.transactionId,
        r.transactionType
),

base_open_aging AS (
    SELECT
        s.snapshotDate,
        s.transactionType,
        s.transactionId,
        s.transactionNumber,
        s.transactionDate,
        s.customerName,
        s.customerId,
        s.transactionTotal,
        COALESCE(a.appliedAmountAsOfDate, 0) AS appliedAmountAsOfDate,
        COALESCE(r.refundedAmountAsOfDate, 0) AS refundedAmountAsOfDate,
        ABS(COALESCE(s.transactionTotal, 0))
            - COALESCE(a.appliedAmountAsOfDate, 0)
            - COALESCE(r.refundedAmountAsOfDate, 0) AS rawOutstandingAmount
    FROM transaction_daily_snapshots s
    LEFT JOIN applied_by_transaction_day a
        ON s.snapshotDate = a.snapshotDate
       AND s.transactionId = a.transactionId
       AND s.transactionType = a.transactionType
    LEFT JOIN refunded_by_transaction_day r
        ON s.snapshotDate = r.snapshotDate
       AND s.transactionId = r.transactionId
       AND s.transactionType = r.transactionType
),

open_rows AS (
    SELECT
        snapshotDate,
        transactionType,
        transactionId,
        transactionNumber,
        transactionDate,
        customerName,
        customerId,
        transactionTotal,
        appliedAmountAsOfDate,
        refundedAmountAsOfDate,
        rawOutstandingAmount,
        CASE
            WHEN rawOutstandingAmount < 0 THEN 0
            ELSE rawOutstandingAmount
        END AS amount,
        datediff(snapshotDate, transactionDate) AS agingDays
    FROM base_open_aging
),

transaction_invoice_map AS (
    SELECT
        transactionId,
        COUNT(DISTINCT invoiceId) AS invoiceCount,
        MAX(invoiceId) AS invoiceId
    FROM links_adjusted
    GROUP BY transactionId
),

single_invoice_transactions AS (
    SELECT
        transactionId,
        invoiceId
    FROM transaction_invoice_map
    WHERE invoiceCount = 1
),

final AS (
    SELECT
        o.snapshotDate,
        'Other Transactions' AS recordType,
        o.transactionType,
        COALESCE(sit.invoiceId, 'UNASSIGNED') AS invoiceId,
        o.transactionId,
        o.transactionNumber,
        o.transactionDate,
        CAST(NULL AS date) AS dueDate,
        o.customerName,
        o.customerId,
        o.transactionTotal,
        o.appliedAmountAsOfDate,
        o.refundedAmountAsOfDate,
        o.rawOutstandingAmount,
        o.amount,
        o.agingDays,
        CASE
            WHEN o.agingDays <= 0 THEN 'Current'
            WHEN o.agingDays BETWEEN 1 AND 30 THEN '1-30'
            WHEN o.agingDays BETWEEN 31 AND 60 THEN '31-60'
            WHEN o.agingDays BETWEEN 61 AND 90 THEN '61-90'
            ELSE '91+'
        END AS agingBucket,
        CASE
            WHEN o.amount > 0 THEN 1
            ELSE 0
        END AS isOpenFlag,
        CASE
            WHEN o.agingDays > 0 AND o.amount > 0 THEN 1
            ELSE 0
        END AS isPastDueFlag,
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
    FROM open_rows o
    LEFT JOIN single_invoice_transactions sit
        ON o.transactionId = sit.transactionId
    LEFT JOIN {{ ref('invoice_opportunity_attributes') }} ioa
        ON sit.invoiceId = ioa.invoiceId
)

SELECT *
FROM final
WHERE amount > 0