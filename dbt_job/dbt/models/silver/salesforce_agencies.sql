{{ config(materialized='table') }}

SELECT
    id              AS agencyAccountId,
    name            AS agencyName
FROM {{ source('silver', 'salesforce_account') }}
WHERE isAgencyC = true