{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
  )
}}

WITH opportunity AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_opportunity') }}
),

sales_rep AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_user') }}
),

advertiser AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_account') }}
),

campaign AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_campaign') }}
),

invoice AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'netsuite_invoices') }}

    {% if is_incremental() %}
    WHERE TRY_CAST(tranDate AS datetime) >= (
        SELECT COALESCE(MAX(tranDate), '1900-01-01')
        FROM {{ this }}
    )
    {% endif %}
),

final AS (
    SELECT
        i.id AS invoiceId,
        i.tranId AS invoiceNumber,
        TRY_CAST(i.tranDate AS date) AS invoiceDate,
        i.dueDate,
        i.custbodySsExternalId AS opportunityId,

        o.name AS opportunityName,
        o.stageName AS opportunityStage,

        c.id AS campaignId,
        c.name AS campaignName,

        adv.id AS advertiserId,
        adv.name AS advertiserName,
        adv.billingCountry AS advertiserCountry,

        sr.id AS salesRepId,
        sr.name AS salesRepName
    FROM invoice i
    LEFT JOIN opportunity o
        ON i.custbodySsExternalId = o.id
    LEFT JOIN advertiser adv
        ON adv.id = o.advertiserC
    LEFT JOIN sales_rep sr
        ON sr.id = o.ownerId
    LEFT JOIN campaign c
        ON c.id = o.campaignId
)

SELECT *
FROM final