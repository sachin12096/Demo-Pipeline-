{{ config(
    materialized='incremental',
    tags=['silver', 'gam', 'region']
) }}

WITH source_data AS (

    SELECT
        AD_UNIT_ID AS adUnitId,
        REGION_NAME AS regionName,
        COUNTRY_NAME AS countryName,
        DEVICE_CATEGORY_NAME AS deviceCategoryName,
        DATE AS date,
        REGION_CRITERIA_ID AS regionCriteriaId,
        COUNTRY_CRITERIA_ID AS countryCriteriaId,
        DEVICE_CATEGORY_ID as deviceCategoryId,
        AD_UNIT_NAME as adUnitName,
        AD_SERVER_IMPRESSIONS AS adServerImpressions,
        AD_SERVER_CLICKS AS adServerClicks,
        AD_SERVER_CTR as adServerCtr,
        DATE_DATA AS dateData
    FROM {{ source('bronze', 'gam_historical_region') }}

    {% if is_incremental() %}
      where DATE > (select max(date) from {{ this }})
    {% endif %}
)

SELECT * FROM source_data
