{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    tags=['gold','sell_thru','inventory','utilization']
) }}

WITH gam_base AS (
    SELECT
        date,
        CAST(lineItemId AS STRING) AS gamLineItemId,
        advertiserName,
        lineItemType,
        placementName,
        orderName,
        adUnitTopName,
        SUM(adServerImpressions) AS impressions
    FROM {{ source('silver', 'gam_historical_master_silver') }}
    GROUP BY 1,2,3,4,5,6,7
),

classified AS (
    SELECT
        date,
        gamLineItemId,
        advertiserName,
        adUnitTopName,
        SUM(CASE WHEN lineItemType IN ('SPONSORSHIP','STANDARD')
                 THEN impressions ELSE 0 END) AS soldImps,
        SUM(CASE WHEN lineItemType = 'HOUSE'
                 THEN impressions ELSE 0 END) AS unsoldImps
    FROM gam_base
    GROUP BY 1,2,3,4
),

sf_map AS (
    SELECT DISTINCT *
    FROM {{ source('silver', 'salesforce_gam_mapping') }}
),

sf_meta AS (
    SELECT
        oli.id AS opportunityLineItemId,
        oli.oppProductProductCategoryC AS productSubType,
        oli.product2Id AS productId,
        COALESCE(oli.oppProductProductNameC, 'Unknown') AS productName,
        COALESCE(oli.oppProductProductCategoryC, 'Unknown') AS productCategory,

        /* Normalized Product Type */
        CASE
            WHEN LOWER(oli.oppProductProductNameC) LIKE '%theater%'
              OR LOWER(oli.oppProductProductNameC) LIKE '%theatre%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%event%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%theatre%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%theater%'
            THEN 'Product Theatres'

            WHEN LOWER(oli.oppProductProductNameC) LIKE '%banner%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%banner%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%web banners%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%ros web%'
            THEN 'Banners'

            WHEN LOWER(oli.oppProductProductNameC) LIKE '%advertorial%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%commercial%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%custom%'
            THEN 'Advertorials'

            WHEN LOWER(oli.oppProductProductNameC) LIKE '%eblast%'
              OR LOWER(oli.oppProductProductNameC) LIKE '%blast%'
              OR LOWER(oli.oppProductProductCategoryC) LIKE '%eblast%'
            THEN 'eBlasts'

            ELSE 'Other'
        END AS productTypeNormalized
    FROM {{ source('silver', 'salesforce_opportunity_line_item') }} oli
),

sfProduct AS (
    SELECT
        id                  AS productId,
        name                AS productName,
        formatC             AS adType
    FROM {{ source('silver', 'salesforce_product') }}
),

sf_final AS (
    SELECT
        sf_meta.*,
        sf_map.gamLineItemId,
        sfProduct.adType
    FROM sf_meta
    LEFT JOIN sf_map
      ON sf_meta.opportunityLineItemId = sf_map.opportunityLineItemId
    LEFT JOIN sfProduct ON sfProduct.productId = sf_meta.productId
),

gam_mapping AS (
    SELECT
        adUnit,
        COALESCE(publication,'Unknown') AS publication,
        COALESCE(speciality,'Unknown') AS gamSpecialty,
        note
    FROM {{ source('silver', 'gam_bu_publication_brand_speciality_mapping') }}
)

SELECT
    g.date,
    sf.adType,
    sf.productSubType,
    sf.productTypeNormalized,
    gm.publication AS publication,
    gm.gamSpecialty AS specialty,
    g.advertiserName AS advertiser,

    SUM(g.soldImps) AS soldImps,
    SUM(g.unsoldImps) AS unsoldImps,
    (SUM(g.soldImps) + SUM(g.unsoldImps)) AS totalImps,
    ROUND(SUM(g.soldImps) / NULLIF(SUM(g.soldImps) + SUM(g.unsoldImps), 0), 4) AS sellThruRate,

    CURRENT_TIMESTAMP() AS load_ts

FROM classified g
LEFT JOIN sf_final sf
  ON g.gamLineItemId = sf.gamLineItemId
LEFT JOIN gam_mapping gm
  ON g.adUnitTopName = gm.adUnit

{% if is_incremental() %}
WHERE g.date > (SELECT MAX(date) FROM {{ this }})
{% endif %}

GROUP BY 1,2,3,4,5,6,7


