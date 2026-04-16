{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
  )
}}

WITH source_data AS (
    SELECT
        {{ convert_yyyymmdd('date') }} AS date,
        pageTitle,
        fullPageUrl,
        country,
        deviceCategory,
        browser,
        CAST(sessionDefaultChannelGroup AS STRING) AS sessionDefaultChannelGroup,
        CAST(sessionSource AS STRING) AS sessionSource,
        CAST(sessionMedium AS STRING) AS sessionMedium,
        CAST(screenPageViews AS FLOAT) AS screenPageViews,
        CAST(totalUsers AS FLOAT) AS totalUsers,
        CAST(sessions AS FLOAT) AS sessions,
        CAST(averageSessionDuration AS FLOAT) AS averageSessionDuration,
        CAST(userEngagementDuration AS FLOAT) AS userEngagementDuration,
        CAST(engagedSessions AS FLOAT) AS engagedSessions,
        CAST(bounceRate AS FLOAT) AS bounceRate,
        CAST(newUsers AS FLOAT) AS newUsers,
        CAST(conversions AS FLOAT) AS conversions,
        CAST(totalRevenue AS FLOAT) AS totalRevenue,
        CAST(account_id AS STRING) AS accountId,
        CAST(account_name AS STRING) AS accountName,
        CAST(property_id AS STRING) AS propertyId,
        CAST(property_name AS STRING) AS propertyName,
        CAST(business_unit AS STRING) AS businessUnit,
        CAST(publication AS STRING) AS publication,
        CAST(url_pattern AS STRING) AS urlPattern,
        CAST(measurement_id AS STRING) AS measurementId
    FROM {{ source('bronze', 'ga4_geo_device_metrics') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
WHERE {{ convert_yyyymmdd('date') }} > (SELECT MAX(date) FROM {{ this }})
{% endif %}
