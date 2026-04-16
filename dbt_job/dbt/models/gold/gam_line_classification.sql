{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['gold', 'dashboard5', 'gam_core']
) }}

WITH sfGamMap AS (
    SELECT
        DISTINCT
        *
    FROM {{ source('silver', 'salesforce_gam_mapping') }}
),

gam_raw AS (
    SELECT
    DISTINCT
        CAST(lineItemId AS string)      AS lineItemId,
        date,
        adUnitTopId,
        adUnitTopName,
        lineItemType,
        adServerImpressions,
        totalLineItemLevelImpressions,
        adServerClicks,
        adServerCtr,
        deviceCategoryName,
        countryName,
        lineItemCostType,
        lineItemCostPerUnit,
        lineItemContractedQuantity,
        lineItemGoalQuantity,
        totalLineItemLevelAllRevenue,
        adServerActiveViewViewableImpressions,
        GREATEST(adServerActiveViewViewableImpressions, adServerImpressions) AS totalAvailableImpressions,
        LEAST(adServerActiveViewViewableImpressions, adServerImpressions) AS deliveredImpressions

    FROM {{ source('silver', 'gam_historical_master_silver') }}
    {% if is_incremental() %}
    WHERE date >= (SELECT MAX(gamDate) FROM {{ this }})
    {% endif %}
),

gam_enriched AS (
    SELECT
        g.*,

        -- SOLD IMPRESSIONS
        CASE
            WHEN g.lineItemType IN (
                'STANDARD','SPONSORSHIP'
            )
            THEN deliveredImpressions
            ELSE 0
        END AS soldImpressions,

        -- UNSOLD = IMPRESSIONS FOR HOUSE TYPE
        CASE
            WHEN g.lineItemType IN (
                'STANDARD','SPONSORSHIP'
            )
            THEN 0
            ELSE deliveredImpressions
        END AS unsoldImpressions
    FROM gam_raw g
),

joined AS (
    SELECT
        m.opportunityLineItemId,
        e.lineItemId,
        e.date              AS gamDate,
        e.adUnitTopId,
        e.adUnitTopName,
        e.lineItemType,
        e.deviceCategoryName AS device,
        e.countryName,
        e.adServerClicks AS clicks,
        e.adServerCtr AS ctr,
        e.deliveredImpressions,
        e.totalAvailableImpressions,
        e.soldImpressions,
        e.unsoldImpressions,
        e.totalLineItemLevelAllRevenue AS gamRevenue
    FROM gam_enriched e
    LEFT JOIN sfGamMap m
      ON CAST(e.lineItemId AS STRING) = m.gamLineItemId
),

agg AS (
    SELECT
        opportunityLineItemId,
        gamDate,
        device,

        SUM(deliveredImpressions) AS deliveredImpressions,
        SUM(totalAvailableImpressions) AS totalAvailableImpressions,
        SUM(soldImpressions) AS soldImpressions,
        SUM(unsoldImpressions) AS unsoldImpressions,
        SUM(clicks) AS clicks,
        SUM(gamRevenue) AS gamRevenue
    FROM joined
    GROUP BY 1,2,3
)

SELECT * FROM agg

