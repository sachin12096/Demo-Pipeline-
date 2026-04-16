{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

WITH source_data AS (
    SELECT
        id,
        matmovisitID AS matmoVisitId,
        url,
        type,
        IdPageView AS idPageView,
        timeSpent,
        title,
        pageIdAction,
        timeSpentPretty,
        eventCategory,
        watchedTime,
        mediaLength,
        eventName,
        mktId,
        assetType,
        eventAction,
        timeToInitialPlay,
        goalName,
        goalId,
        mediaType,
        pageLoadTimeMilliseconds,
        syndicationCode,
        isLiveData,
        pageId,
        dimension9,
        dimension10,
        dimension11,
        dimension12,
        dimension13,
        dimension14,
        media_progress AS mediaProgress,
        media_title AS mediaTitle,

        CAST(ingestionDate AS DATE) AS ingestionDate,

        idSite,
        markstatus
    FROM {{ source('bronze', 'matomo_VisitDetails') }}

    {% if is_incremental() %}
      WHERE ingestionDate > (SELECT MAX(ingestionDate) FROM {{ this }})
    {% endif %}
)

SELECT * FROM source_data;
