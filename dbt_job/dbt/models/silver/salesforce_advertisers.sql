{{ config(materialized='table') }}

SELECT
    id                  AS advertiserAccountId,
    name                AS advertiserName
FROM {{ source('silver', 'salesforce_account') }}
WHERE isAdvertiserC = true
