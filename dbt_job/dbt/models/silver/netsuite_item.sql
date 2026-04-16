{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        CAST(copydescription AS STRING) AS copyDescription,
        CAST(costestimatetype AS STRING) AS costEstimateType,
        {{ convert_yyyymmddhhmmss('createddate') }} AS createdDate,
        CASE WHEN LOWER(TRIM(CAST(createrevenueplanson AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(createrevenueplanson AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS createRevenuePlansOn,
        CASE WHEN LOWER(TRIM(CAST(custitem_ss_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custitem_ss_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custitemSsExportSuccess,
        CAST(custitem_ss_external_id AS STRING) AS custitemSsExternalId,
        CAST(deferredrevenueaccount AS STRING) AS deferredRevenueAccount,
        CASE WHEN LOWER(TRIM(CAST(deferrevrec AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(deferrevrec AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS deferRevRec,
        CAST(deposit AS STRING) AS deposit,
        CASE WHEN LOWER(TRIM(CAST(directrevenueposting AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(directrevenueposting AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS directRevenuePosting,
        CAST(displayname AS STRING) AS displayName,
        CASE WHEN LOWER(TRIM(CAST(enforceminqtyinternally AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(enforceminqtyinternally AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS enforceMinQtyInternally,
        CAST(fullname AS STRING) AS fullName,
        CASE WHEN LOWER(TRIM(CAST(generateaccruals AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(generateaccruals AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS generateAccruals,
        CAST(id AS STRING) AS id,
        CASE WHEN LOWER(TRIM(CAST(includechildren AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(includechildren AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS includeChildren,
        CAST(incomeaccount AS STRING) AS incomeAccount,
        CASE WHEN LOWER(TRIM(CAST(isdropshipitem AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isdropshipitem AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isDropShipItem,
        CASE WHEN LOWER(TRIM(CAST(isfulfillable AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isfulfillable AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isFulfillable,
        CASE WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isinactive AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isInactive,
        CASE WHEN LOWER(TRIM(CAST(isonline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isonline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isOnline,
        CASE WHEN LOWER(TRIM(CAST(isspecialorderitem AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isspecialorderitem AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isSpecialOrderItem,
        CAST(itemid AS STRING) AS itemId,
        CAST(itemtype AS STRING) AS itemType,
        {{ convert_yyyymmddhhmmss('lastmodifieddate') }} AS lastModifiedDate,
        {{ to_float('lastpurchaseprice') }} AS lastPurchasePrice,
        CAST(links AS STRING) AS links,
        CASE WHEN LOWER(TRIM(CAST(matchbilltoreceipt AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(matchbilltoreceipt AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS matchBillToReceipt,
        CASE WHEN LOWER(TRIM(CAST(printitems AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(printitems AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS printItems,
        CAST(revenuerecognitionrule AS STRING) AS revenueRecognitionRule,
        CAST(revrecforecastrule AS STRING) AS revRecForecastRule,
        CASE WHEN LOWER(TRIM(CAST(shipindividually AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(shipindividually AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS shipIndividually,
        CAST(subsidiary AS STRING) AS subsidiary,
        CAST(subtype AS STRING) AS subtype,
        {{ to_float('averagecost') }} AS averageCost

    FROM {{ source('bronze', 'netsuite_item') }}

)
SELECT * FROM source_data


{% if is_incremental() %}
    WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}