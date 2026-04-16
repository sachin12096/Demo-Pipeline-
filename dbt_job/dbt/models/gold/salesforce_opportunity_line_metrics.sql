{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['gold', 'dashboard5', 'sf_core']
) }}

WITH sfOpp AS (
    SELECT
        id                          AS opportunityId,
        name                        AS dealName,
        advertiserC                 AS advertiserAccountId,
        accountId                   AS agencyAccountId,
        COALESCE(partnerAccountC, partnerAccountId)           AS partnerAccountId,
        stageName,
        isWon,
        invoiceC                    AS invoiceId,
        royaltyC                    AS royaltyAmount
    FROM {{ source('silver', 'salesforce_opportunity') }}
),

sfOli AS (
    SELECT
        id                  AS opportunityLineItemId,
        opportunityId,
        product2Id          AS productId,
        totalPrice          AS contractedRevenue,
        numberOfPagesC      AS adPages,
        issueDateC AS issueDate,
        lastModifiedDate,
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

sfProduct AS (
    SELECT DISTINCT * FROM {{ source('silver', 'salesforce_product_mapping') }}
),

advertisers AS (
    SELECT * FROM {{ source('silver', 'salesforce_advertisers') }}
),

partners AS (
    SELECT * FROM {{ source('silver', 'salesforce_partners') }}
    ),

agencies AS (
    SELECT * FROM {{ source('silver', 'salesforce_agencies') }}
)

SELECT
    oli.opportunityLineItemId,
    oli.opportunityId,
    oli.productId,
    oli.contractedRevenue,
    oli.adPages,
    oli.issueDate,
    oli.lastModifiedDate,

    opp.invoiceId,
    opp.dealName,
    opp.stageName,
    opp.isWon,
    opp.royaltyAmount,

    -- Advertiser
    opp.advertiserAccountId,
    adv.advertiserName,

    -- Agency
    opp.agencyAccountId,
    ag.agencyName,

    -- Partner
    opp.partnerAccountId,
    par.partnerName,

    prod.productName,
    prod.salesType,
    prod.engagementType,
    prod.productChannel,

    sc.salesChannelName,
    sc.salesChannelSpeciality,
    sc.salesChannelSalesTeam,
    sc.doesThisScHaveAPrintPublication

FROM sfOli oli
LEFT JOIN sfOpp opp
  ON opp.opportunityId = oli.opportunityId

LEFT JOIN sfProduct prod
  ON prod.productId = oli.productId

LEFT JOIN advertisers adv
  ON adv.advertiserAccountId = opp.advertiserAccountId

LEFT JOIN agencies ag
  ON ag.agencyAccountId = opp.agencyAccountId

LEFT JOIN partners par
  ON par.partnerAccountId = opp.partnerAccountId

LEFT JOIN salesChannel sc
  ON oli.salesChannelId = sc.salesChannelId

{% if is_incremental() %}
WHERE oli.lastModifiedDate >= (
    SELECT MAX(lastModifiedDate) FROM {{ this }}
)
{% endif %}