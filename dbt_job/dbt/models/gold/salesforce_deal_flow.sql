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
opportunity_line_item AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_opportunity_line_item') }}
),
campaign AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'salesforce_campaign') }}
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
invoice AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'netsuite_invoice') }}
),
marketo_salesforce_mapping AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_marketo_mapping') }}
),
gam_salesforce_mapping AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_gam_mapping') }}
),
delivered_line_item AS (
    SELECT
        oli.id AS opportunityLineItemId,
        oli.opportunityId AS opportunityId,
        CASE
            WHEN (m.marketoEmailId IS NOT NULL) OR (g.gamLineItemId IS NOT NULL) THEN 1
            ELSE 0
        END AS isDelivered
    FROM opportunity_line_item oli
    LEFT JOIN marketo_salesforce_mapping m
        ON  oli.id = m.opportunityLineItemId
    LEFT JOIN gam_salesforce_mapping g
        ON oli.id = g.opportunityLineItemId
)
SELECT
    CAST(o.issueDateInternalFormat2C AS date) AS createdDate,
    o.stageName AS opportunityStage,
    adv.name AS advertiserName,
    adv.billingCountry AS advertiserCountry,
    sr.name AS salesRepName,
    p.name AS productName,
    p.formatC AS productFormat,
    c.name as campaignName,
    SUM(oli.totalPrice) AS opportunityAmount,
    SUM(oli.totalPrice) AS pipelineAmount,
    SUM((o.probability * oli.totalPrice ) / 100) AS weightedPipelineAmount,
    SUM(CASE
        WHEN o.stageName = 'Proposal' THEN oli.totalPrice
        ELSE 0
    END) AS proposalAmount,
    SUM(CASE
        WHEN o.stageName = 'Closed Won' THEN oli.totalPrice
        ELSE 0
    END) AS closedWonAmount,
    SUM(oli.totalPrice * d.isDelivered) AS deliveredAmount,
    SUM(CASE
        WHEN i.status = 'A' THEN i.custbodyStcTotalAfterDiscount
        ELSE 0
    END) AS invoicedAmount,
    SUM(CASE
        WHEN i.status = 'B' THEN i.custbodyStcTotalAfterDiscount
        ELSE 0
    END) AS collectedAmount

FROM opportunity o
LEFT JOIN advertiser adv
    ON adv.id = o.advertiserC
LEFT JOIN sales_rep sr
    ON sr.id = o.ownerId
LEFT JOIN opportunity_line_item oli
    ON o.id = oli.opportunityId
LEFT JOIN delivered_line_item d
    ON oli.id = d.opportunityLineItemId
LEFT JOIN product p
    ON oli.product2Id = p.id
LEFT JOIN invoice i
    ON i.custbodySsExternalId = o.id
LEFT JOIN campaign c
    ON c.id = o.campaignId
GROUP BY ALL
;
