{{ config(
    materialized='incremental',
    incremental_strategy='merge',
) }}

WITH sfProduct AS (
    SELECT DISTINCT * FROM {{ source('silver', 'salesforce_product_mapping') }}
),

advertisers AS (
    SELECT DISTINCT * FROM {{ source('silver', 'salesforce_advertisers') }}
),

sfOli AS (
    SELECT
        DISTINCT
            id                  AS opportunityLineItemId,
            opportunityId,
            product2Id          AS productId,
            lastModifiedDate,
            issueDateC          AS issueDate,
            quantity,
            opportunityProductSalesChannelC as salesChannelId
    FROM {{ source('silver', 'salesforce_opportunity_line_item') }}
),

salesChannel AS (
    SELECT
        id AS salesChannelId,
        name AS salesChannelName,
        salesChannelSpeciality,
        salesChannelSalesTeam,
        doesThisScHaveAPrintPublication

    FROM {{ source('silver', 'salesforce_sales_channel') }}
),

sfOpp AS (
    SELECT
        DISTINCT
            id                          AS opportunityId,
            name                        AS dealName,
            advertiserC                 AS advertiserAccountId,
            stageName,
            isWon,
            closeDate,
            lastModifiedDate
    FROM {{ source('silver', 'salesforce_opportunity') }}
),

base AS (
    SELECT
        oli.opportunityLineItemId,
        oli.quantity,
        opp.advertiserAccountId,
        adv.advertiserName,
        p.salesType,
        p.engagementType,
        sc.salesChannelName,
        sc.salesChannelSpeciality,
        sc.salesChannelSalesTeam,
        sc.doesThisScHaveAPrintPublication,

        LOWER(
            REGEXP_REPLACE(p.productChannel, ' ', '_')
            || '_'
            || REGEXP_REPLACE(p.productName, ' ', '_')
        ) AS inventoryCategory,

        YEAR(oli.issueDate)  AS yearNum,
        MONTH(oli.issueDate) AS monthNum,
        MAKE_DATE(YEAR(oli.issueDate), MONTH(oli.issueDate), 1) AS monthStartDate


    FROM sfOli oli
    LEFT JOIN sfOpp opp
        ON opp.opportunityId = oli.opportunityId
    LEFT JOIN sfProduct p
        ON oli.productId = p.productId
    LEFT JOIN advertisers adv
        ON opp.advertiserAccountId = adv.advertiserAccountId
    LEFT JOIN salesChannel sc
        ON oli.salesChannelId = sc.salesChannelId

    WHERE
    opp.isWon = 1
    AND p.salesType IS NOT NULL
    AND p.engagementType IS NOT NULL
    AND p.productChannel IS NOT NULL
    AND p.productName IS NOT NULL
)

SELECT
    advertiserAccountId,
    advertiserName,
    salesType,
    engagementType,
    inventoryCategory,
    yearNum,
    monthNum,
    monthStartDate,
    salesChannelName,
    salesChannelSpeciality,
    salesChannelSalesTeam,
    doesThisScHaveAPrintPublication,
    CASE
        WHEN inventoryCategory in ('email_banner_ad', 'email_native_ad')
            THEN COUNT(DISTINCT opportunityLineItemId)
        ELSE SUM(quantity)
    END AS soldInventoryLevel
FROM base
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12;