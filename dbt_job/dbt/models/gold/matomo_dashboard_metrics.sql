{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

{% set rules = get_matomo_mapping_rules() %}

WITH visit_header AS (
    SELECT * FROM {{ source('silver', 'matomo_visit_header') }}
),
visit_details AS (
    SELECT * FROM {{ source('silver', 'matomo_visit_details') }}
),
mapping_data AS (
    SELECT * FROM {{ source('silver', 'matomo_site_bu_pub_brand_spec_mapping') }}
),

base AS (
    SELECT
        vd.id,
        vh.idVisit,
        vh.idSite,
        vd.url,
        vd.eventAction,
        vd.eventCategory,
        vd.title,
        CAST(vh.serverDatePretty AS DATE) AS eventDate,
        vh.deviceType,
        vh.country,
        TRY_CAST(vd.mediaLength AS INT) AS mediaLength,
        TRY_CAST(vd.watchedTime AS INT) AS watchedTime,
        vd.mediaType,
        CASE WHEN TRY_CAST(vd.watchedTime AS INT) > 0 THEN 'Viewed' ELSE 'Unviewed' END AS view_status,
        map.publicationBrand,
        map.specialty,
        map.businessUnit,
        map.matomoMeasurableName
    FROM visit_details vd
    JOIN visit_header vh
      ON vd.matmovisitID = vh.idVisit AND vd.idSite = vh.idSite
    LEFT JOIN mapping_data map
      ON vh.idSite = map.idSite
),

refined AS (
    SELECT *,
        CASE
            {% for rule in rules %}
                WHEN LOWER(url) LIKE '{{ rule.pattern }}' THEN '{{ rule.publication }}'
            {% endfor %}
            ELSE publicationBrand
        END AS resolved_publication,

        CASE
            {% for rule in rules %}
                WHEN LOWER(url) LIKE '{{ rule.pattern }}' THEN '{{ rule.business_unit }}'
            {% endfor %}
            ELSE businessUnit
        END AS resolved_businessUnit,

        CASE
            {% for rule in rules %}
                WHEN LOWER(url) LIKE '{{ rule.pattern }}' THEN '{{ rule.specialty }}'
            {% endfor %}
            ELSE specialty
        END AS resolved_specialty
    FROM base
),

video_sessions AS (
    SELECT
        idVisit,
        idSite,
        title,
        eventDate,
        MAX(matomoMeasurableName) as idSiteName,
        MAX(COALESCE(watchedTime, 0)) AS watchedTime,
        MAX(COALESCE(mediaLength, 0)) AS mediaLength,
        MAX(CASE WHEN eventAction = 'play' THEN 1 ELSE 0 END) AS totalVideoPlays,
        MAX(deviceType) AS deviceType,
        MAX(country) AS country,
        MAX(resolved_publication) AS publicationBrand,
        MAX(resolved_specialty) AS specialty,
        MAX(resolved_businessUnit) AS businessUnit,
        CASE WHEN MAX(COALESCE(watchedTime, 0)) >= MAX(COALESCE(mediaLength, 0))
             THEN 1 ELSE 0 END AS videoCompleted
    FROM refined
    WHERE eventCategory = 'MediaVideo' OR mediaType = 'video'
    GROUP BY idVisit, idSite, title, eventDate
),

aggregated AS (
    SELECT
        eventDate,
        publicationBrand,
        specialty,
        businessUnit,
        country,
        deviceType,
        ANY_VALUE(idVisit) as idVisit,
        ANY_VALUE(idSite) as idSite,
        ANY_VALUE(idSiteName) as idSiteName,
        ANY_VALUE(title) as title,
        SUM(totalVideoPlays) AS totalVideoPlays,
        SUM(videoCompleted) AS totalVideoCompletions,
        SUM(LEAST(watchedTime, mediaLength)) AS totalVideoViewedSeconds,
        SUM(watchedTime) AS totalVideoWatchedSeconds,
        SUM(
            CASE
                WHEN mediaLength > watchedTime THEN mediaLength - watchedTime
                ELSE 0
            END
        ) AS totalVideoUnviewedSeconds
    FROM video_sessions
    GROUP BY eventDate, publicationBrand, specialty, businessUnit, country, deviceType
)

SELECT * FROM aggregated
{% if is_incremental() %}
WHERE aggregated.eventDate > (SELECT MAX(eventDate) FROM {{ this }})
{% endif %}
