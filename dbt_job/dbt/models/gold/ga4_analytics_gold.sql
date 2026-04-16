{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    tags = ['gold', 'ga4', 'dashboard1'],
  )
}}

WITH base_data AS (
    SELECT *
    FROM {{ source('silver', 'ga4_geo_device_metrics') }}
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
)

SELECT *
FROM joined_data

{% if is_incremental() %}
WHERE joined_data.date > (SELECT MAX(date) FROM {{ this }})
{% endif %}
