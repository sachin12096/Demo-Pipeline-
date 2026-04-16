{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='salesChannelId'
  )
}}

WITH source_data AS (

    SELECT
        id,
        name,
        doesThisScHaveAPrintPublication,
        systemModstamp
    FROM {{ ref('salesforce_sales_channel') }}

    {% if is_incremental() %}
        WHERE systemModstamp >= (
            SELECT COALESCE(MAX(systemModstamp), TIMESTAMP('1900-01-01 00:00:00'))
            FROM {{ this }}
        )
    {% endif %}

),

filtered AS (

    SELECT
        CAST(id AS STRING) AS salesChannelId,
        CAST(name AS STRING) AS salesChannelName,
        CAST(systemModstamp AS TIMESTAMP) AS systemModstamp,
        current_timestamp() AS dwUpdatedAt
    FROM source_data
    WHERE doesThisScHaveAPrintPublication = TRUE

)

SELECT *
FROM filtered