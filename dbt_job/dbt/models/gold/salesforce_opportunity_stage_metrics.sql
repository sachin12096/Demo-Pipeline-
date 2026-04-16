{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
  )
}}

WITH
opportunity AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_opportunity') }}
),

campaign AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'salesforce_campaign') }}
),

sales_rep AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_user') }}
),
advertiser AS (
    SELECT DISTINCT  *
    FROM {{ source('silver', 'salesforce_account') }}
)

SELECT
    o.id AS opportunityId,
    CAST(o.issueDateInternalFormat2C AS date) AS issueDate,
    o.stageName AS opportunityStage,
    adv.name AS advertiserName,
    adv.billingCountry AS advertiserCountry,
    sr.name AS salesRepName,
    c.name as campaignName

FROM opportunity o
LEFT JOIN advertiser adv
    ON adv.id = o.advertiserC
LEFT JOIN sales_rep sr
    ON sr.id = o.ownerId
LEFT JOIN campaign c
    ON c.id = o.campaignId