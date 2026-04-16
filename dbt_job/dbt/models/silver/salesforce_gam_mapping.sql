{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
  )
}}
WITH source_data AS (
    SELECT
        AppRowId AS appRowId,
        CAST(opportunity_id AS STRING) AS opportunityId,
        CAST(opportunity_lineitem_id AS STRING) AS opportunityLineItemId,
        CAST(gam_lineitem_id AS STRING) AS gamLineItemId
    FROM {{ source('bronze', 'salesforce_gam_mapping') }}

)

SELECT * FROM source_data
