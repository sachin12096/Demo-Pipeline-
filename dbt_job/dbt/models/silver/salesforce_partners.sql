{{ config(materialized='table') }}

SELECT
    id              AS partnerAccountId,
    name            AS partnerName
FROM {{ source('silver', 'salesforce_account') }}
WHERE isPartnerC = true