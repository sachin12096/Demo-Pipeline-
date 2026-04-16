{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        CAST(accountinglinetype AS STRING) AS accountingLineType,
        CASE WHEN LOWER(TRIM(CAST(cleared AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(cleared AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS cleared,
        CASE WHEN LOWER(TRIM(CAST(commitmentfirm AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(commitmentfirm AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS commitmentFirm,
        CAST(costestimatetype AS STRING) AS costEstimateType,
        CAST(createdfrom AS STRING) AS createdFrom,
        {{ to_float('debitforeignamount') }} AS debitForeignAmount,
        CASE WHEN LOWER(TRIM(CAST(donotdisplayline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(donotdisplayline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS doNotDisplayLine,
        CASE WHEN LOWER(TRIM(CAST(donotprintline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(donotprintline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS doNotPrintLine,
        CASE WHEN LOWER(TRIM(CAST(dropship AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(dropship AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS dropship,
        {{ convert_yyyymmddhhmmss('duedate') }} AS dueDate,
        CASE WHEN LOWER(TRIM(CAST(eliminate AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(eliminate AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS eliminate,
        CAST(entity AS STRING) AS entity,
        CAST(expenseaccount AS STRING) AS expenseAccount,
        {{ to_float('foreignamount') }} AS foreignAmount,
        {{ to_float('fxamountlinked') }} AS fxAmountLinked,
        CASE WHEN LOWER(TRIM(CAST(hascostline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(hascostline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS hasCostLine,
        CASE WHEN LOWER(TRIM(CAST(hasfulfillableitems AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(hasfulfillableitems AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS hasFulfillableItems,
        CAST(id AS STRING) AS id,
        CASE WHEN LOWER(TRIM(CAST(isbillable AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isbillable AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isBillable,
        CASE WHEN LOWER(TRIM(CAST(isclosed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isclosed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isClosed,
        CASE WHEN LOWER(TRIM(CAST(iscogs AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(iscogs AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isCogs,
        CASE WHEN LOWER(TRIM(CAST(iscustomglline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(iscustomglline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isCustomGlLine,
        CASE WHEN LOWER(TRIM(CAST(isfullyshipped AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isfullyshipped AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isFullyShipped,
        CASE WHEN LOWER(TRIM(CAST(isfxvariance AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isfxvariance AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isFxVariance,
        CASE WHEN LOWER(TRIM(CAST(isinventoryaffecting AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isinventoryaffecting AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isInventoryAffecting,
        CASE WHEN LOWER(TRIM(CAST(isrevrectransaction AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isrevrectransaction AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isRevRecTransaction,
        CASE WHEN LOWER(TRIM(CAST(kitcomponent AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(kitcomponent AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS kitComponent,
        {{ convert_yyyymmddhhmmss('linecreateddate') }} AS lineCreatedDate,
        {{ convert_yyyymmddhhmmss('linelastmodifieddate') }} AS lineLastModifiedDate,
        {{ to_float('linesequencenumber') }} AS lineSequenceNumber,
        CAST(links AS STRING) AS links,
        CASE WHEN LOWER(TRIM(CAST(mainline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(mainline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS mainLine,
        CASE WHEN LOWER(TRIM(CAST(matchbilltoreceipt AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(matchbilltoreceipt AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS matchBillToReceipt,
        CAST(memo AS STRING) AS memo,
        CASE WHEN LOWER(TRIM(CAST(needsrevenueelement AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(needsrevenueelement AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS needsRevenueElement,
        {{ to_float('netamount') }} AS netAmount,
        CAST(oldcommitmentfirm AS STRING) AS oldCommitmentFirm,
        CASE WHEN LOWER(TRIM(CAST(processedbyrevcommit AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(processedbyrevcommit AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS processedByRevCommit,
        {{ to_float('quantitybilled') }} AS quantityBilled,
        {{ to_float('quantityrejected') }} AS quantityRejected,
        {{ to_float('quantityshiprecv') }} AS quantityShipRecv,
        CASE WHEN LOWER(TRIM(CAST(specialorder AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(specialorder AS STRING)))
            IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS specialOrder,
        CAST(subsidiary AS STRING) AS subsidiary,
        CASE WHEN LOWER(TRIM(CAST(taxline AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(taxline AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS taxLine,
        CAST(transaction AS STRING) AS transaction,
        {{ to_float('transactiondiscount') }} AS transactionDiscount,
        {{ to_float('uniquekey') }} AS uniqueKey

    FROM {{ source('bronze','netsuite_transaction_line') }}
)


SELECT * FROM source_data


{% if is_incremental() %}
    WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}