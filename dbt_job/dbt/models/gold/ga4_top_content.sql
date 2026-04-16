{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    tags = ['gold', 'ga4', 'top_content', 'dashboard1'],
  )
}}

WITH base_data AS (
    SELECT *
    FROM {{ source('silver', 'ga4_geo_device_metrics') }}
    {% if is_incremental() %}
        WHERE date > (SELECT MAX(date) FROM {{ this }})
    {% endif %}
),

mapping_data AS (
    SELECT *
    FROM {{ source('silver', 'ga4_bu_pub_brand_spec_mapping') }}
),

joined_data AS (
    SELECT
        base.*,
        map.specialty
    FROM base_data AS base
    LEFT JOIN mapping_data AS map
        ON base.propertyId = map.ga4PropertyId
        AND base.businessUnit = map.businessUnit
        AND base.publication = map.publicationBrand
),

aggregated AS (
    SELECT
        date,
        publication,
        country,
        deviceCategory,
        specialty,
        businessUnit,
        pageTitle,
        sessionDefaultChannelGroup,
        fullPageUrl,
        SUM(screenPageViews) AS totalPageViews,
        SUM(averageSessionDuration) as totalAverageSessionDuration
    FROM joined_data
    GROUP BY
        date,
        publication,
        country,
        deviceCategory,
        specialty,
        businessUnit,
        pageTitle,
        sessionDefaultChannelGroup,
        fullPageUrl
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY date, publication, country, deviceCategory, specialty, businessUnit, pageTitle, sessionDefaultChannelGroup, fullPageUrl
            ORDER BY totalPageViews DESC
        ) AS rnk
    FROM aggregated
)

SELECT
    date,
    publication,
    country,
    deviceCategory,
    specialty,
    businessUnit,
    pageTitle,
    sessionDefaultChannelGroup,
    fullPageUrl,
    totalPageViews,
    totalAverageSessionDuration
FROM ranked
WHERE rnk <= 10
ORDER BY date, totalPageViews DESC;
