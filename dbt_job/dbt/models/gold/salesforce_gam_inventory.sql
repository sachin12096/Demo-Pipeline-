{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['dashboard5', 'mart']
) }}

WITH sf_oli AS (
    SELECT
        CAST(opportunityLineItemId AS STRING) AS opportunityLineItemId,
        advertiserAccountId,
        advertiserName,
        contractedRevenue,
        productName,
        salesType,
        engagementType,
        productChannel,
        salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication,
        DATE_TRUNC('month', issueDate) AS revenue_month
    FROM {{ ref('salesforce_opportunity_line_metrics') }}
),

sf_map AS (
    SELECT DISTINCT
        CAST(gamLineItemId AS STRING)          AS gamLineItemId,
        CAST(opportunityLineItemId AS STRING)  AS opportunityLineItemId
    FROM {{ source('silver', 'salesforce_gam_mapping') }}
),


mapped_daily AS (
    SELECT
        glc.opportunityLineItemId,
        DATE_TRUNC('month', glc.gamDate) AS month,

        SUM(glc.deliveredImpressions)      AS delivered,
        SUM(glc.totalAvailableImpressions) AS available,
        SUM(glc.soldImpressions)           AS sold,
        SUM(glc.unsoldImpressions)         AS unsold
    FROM {{ ref('gam_line_classification') }} glc
    WHERE glc.opportunityLineItemId IS NOT NULL
    GROUP BY 1,2
),


mapped_monthly AS (
    SELECT
        sfo.advertiserAccountId,
        sfo.advertiserName,
        COALESCE(sfo.advertiserAccountId, CONCAT('SF:', sfo.advertiserName)) AS advertiserKey,
        md.month,
        sfo.productName,
        sfo.salesType,
        sfo.engagementType,
        sfo.productChannel,
        sfo.salesChannelName,
        sfo.salesChannelSpeciality,
        sfo.salesChannelSalesTeam,
        sfo.doesThisScHaveAPrintPublication,

        SUM(md.delivered) AS monthDeliveredImpressions,
        SUM(md.available) AS monthTotalAvailableImpressions,
        SUM(md.sold)      AS monthSoldImpressions,
        SUM(md.unsold)    AS monthUnsoldImpressions,

        SUM(
            CASE
                WHEN md.month = sfo.revenue_month THEN sfo.contractedRevenue
                ELSE 0
            END
        ) AS monthContractedRevenue
    FROM mapped_daily md
    LEFT JOIN sf_oli sfo
      ON sfo.opportunityLineItemId = md.opportunityLineItemId
    GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12
),

unmapped_daily AS (
    SELECT
        DATE_TRUNC('month', g.date) AS month,
        g.advertiserName            AS advertiserName,

        SUM(LEAST(g.adServerActiveViewViewableImpressions, g.adServerImpressions)) AS delivered,
        SUM(GREATEST(g.adServerActiveViewViewableImpressions, g.adServerImpressions)) AS available,

        SUM(
            CASE
                WHEN g.lineItemType IN (
                    'STANDARD','SPONSORSHIP'
                )
                THEN LEAST(g.adServerActiveViewViewableImpressions, g.adServerImpressions)
                ELSE 0
            END
        ) AS sold,

        SUM(
            CASE
                WHEN g.lineItemType IN (
                    'STANDARD','SPONSORSHIP'
                )
                THEN 0
                ELSE LEAST(g.adServerActiveViewViewableImpressions, g.adServerImpressions)
            END
        ) AS unsold
    FROM {{ source('silver', 'gam_historical_master_silver') }} g
    LEFT JOIN sf_map m
      ON CAST(g.lineItemId AS STRING) = m.gamLineItemId
    WHERE m.opportunityLineItemId IS NULL
      AND g.advertiserName IS NOT NULL
    GROUP BY 1,2
),

unmapped_monthly AS (
    SELECT
        NULL AS advertiserAccountId,
        advertiserName,
        LOWER(TRIM(advertiserName)) AS advertiserKey,
        month,

        NULL AS productName,
        NULL AS salesType,
        NULL AS engagementType,
        NULL AS productChannel,
        NULL AS salesChannelName,
        NULL AS salesChannelSpeciality,
        NULL AS salesChannelSalesTeam,
        FALSE AS doesThisScHaveAPrintPublication,

        delivered AS monthDeliveredImpressions,
        available AS monthTotalAvailableImpressions,
        sold      AS monthSoldImpressions,
        unsold    AS monthUnsoldImpressions,

        NULL AS monthContractedRevenue
    FROM unmapped_daily
),


unioned AS (
    SELECT * FROM mapped_monthly
    UNION ALL
    SELECT * FROM unmapped_monthly
),

final AS (
    SELECT
        advertiserAccountId,
        advertiserName,
        month,
        productName,
        salesType,
        engagementType,
        productChannel,
        salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication,
        monthDeliveredImpressions,
        monthTotalAvailableImpressions,
        monthSoldImpressions,
        monthUnsoldImpressions,
        monthContractedRevenue,

        AVG(monthDeliveredImpressions) OVER (
            PARTITION BY advertiserKey
            ORDER BY month
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS capacity3mAvgDelivered,

        AVG(monthTotalAvailableImpressions) OVER (
            PARTITION BY advertiserKey
            ORDER BY month
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS capacity3mAvgAvailable,

        AVG(monthSoldImpressions) OVER (
            PARTITION BY advertiserKey
            ORDER BY month
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS capacity3mAvgSold,

        AVG(monthUnsoldImpressions) OVER (
            PARTITION BY advertiserKey
            ORDER BY month
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS capacity3mAvgUnsold,

        AVG(monthContractedRevenue) OVER (
            PARTITION BY advertiserKey
            ORDER BY month
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS revenue3mAvgContracted
    FROM unioned
)

SELECT *
FROM final
ORDER BY advertiserName, month;