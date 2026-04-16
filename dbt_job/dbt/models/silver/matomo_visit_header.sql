{{ config(
    materialized='incremental',
    incremental_strategy='merge'
) }}

WITH source_data AS (
    SELECT
        id,
        idSite,
        siteName,
        CAST(lastActionDateTime AS timestamp) AS lastActionDateTime,
        CAST(serverDatePretty AS date) AS serverDatePretty,
        visitorType,
        referrerUrl,
        visitCount,
        campaignName,
        idVisit,
        visitDuration,
        deviceType,
        deviceModel,
        operatingSystemName,
        browserName,
        country,
        countryCode,
        region,
        regionCode,
        city,
        latitude,
        longitude,
        visitConverted,
        daysSinceLastVisit,
        referrerSocialNetworkUrl,
        serverTimestamp,

        goalConversions,
        visitIp,
        visitorId,
        fingerprint,
        siteCurrency,
        firstActionTimestamp,
        userId,
        visitorTypeIcon,
        visitEcommerceStatus,
        daysSinceFirstVisit,
        daysSinceLastEcommerceOrder,
        searches,
        actions,
        interactions,
        referrerType,
        referrerTypeName,
        referrerName,
        referrerKeyword,
        referrerKeywordPosition,
        referrerSearchEngineUrl,
        referrerSocialNetworkIcon,
        languageCode,
        language,
        deviceTypeIcon,
        deviceBrand,
        operatingSystem,
        browserFamily,
        browserFamilyDescription,
        browser,
        browserCode,
        browserVersion,
        {{ to_float('totalEcommerceRevenue') }} AS totalEcommerceRevenue,
        {{ to_float('totalEcommerceConversions') }} AS totalEcommerceConversions,
        {{ to_float('totalEcommerceItems') }} AS totalEcommerceItems,
        {{ to_float('totalAbandonedCartsRevenue') }} AS totalAbandonedCartsRevenue,

        -- Geo and additional dimensions
        continent,
        continentCode,
        dimension4,
        dimension5,

        -- Ad campaign data
        adClickId,
        adProviderId,
        adProviderName,
        campaignId,
        campaignContent,
        campaignKeyword,
        campaignMedium,
        campaignSource,
        campaignGroup,
        campaignPlacement,

        -- Event data
        events

    FROM {{ source('bronze', 'matomo_VisitHeader') }}

    {% if is_incremental() %}
      WHERE lastActionDateTime > (SELECT MAX(lastActionDateTime) FROM {{ this }})
    {% endif %}
)

SELECT * FROM source_data;
