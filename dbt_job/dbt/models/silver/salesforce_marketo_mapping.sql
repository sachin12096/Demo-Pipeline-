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
        {{ to_bigint('marketo_email_id') }} AS marketoEmailId,
        CAST(marketo_click_url AS STRING) AS marketoClickUrl
    FROM {{ source('bronze', 'salesforce_marketo_mapping') }}
)

SELECT * FROM source_data
