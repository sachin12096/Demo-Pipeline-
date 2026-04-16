{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        id='id'
    )
}}


WITH source_data AS (
    SELECT
        CAST(abbrevtype AS STRING) AS abbrevType,
        CAST(balsegstatus AS STRING) AS balsegStatus,
        CAST(billingstatus AS STRING) AS billingStatus,
        {{ convert_yyyymmddhhmmss('closedate') }} AS closeDate,
        CAST(createdby AS STRING) AS createdBy,
        {{ convert_yyyymmddhhmmss('createddate') }} AS createdDate,
        CAST(createdfrommerge AS STRING) AS createdFromMerge,
        CAST(currency AS STRING) AS currency,
        CASE WHEN LOWER(TRIM(CAST(custbody_9997_autocash_assertion_field AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_9997_autocash_assertion_field AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbody9997AutocashAssertionField,
        CASE WHEN LOWER(TRIM(CAST(custbody_9997_is_for_ep_dd AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_9997_is_for_ep_dd AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbody9997IsForEpDd,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_3pl_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_3pl_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySs3plExportSuccess,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_acknowledgement_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_acknowledgement_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsAcknowledgementSuccess,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_auto_bill AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_auto_bill AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsAutoBill,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_auto_fulfill AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_auto_fulfill AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsAutoFulfill,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_create_cash_refund AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_create_cash_refund AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsCreateCashRefund,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_create_customer_deposit AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_create_customer_deposit AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsCreateCustomerDeposit,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_create_item_receipt AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_create_item_receipt AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsCreateItemReceipt,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_create_refund AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_create_refund AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsCreateRefund,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_export_failed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_export_failed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsExportFailed,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsExportSuccess,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_fulfill_and_bill AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_fulfill_and_bill AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsFulfillAndBill,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_ignore_line_items AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_ignore_line_items AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsIgnoreLineItems,
        CAST(customform AS STRING) AS customForm,
        CAST(customtype AS STRING) AS customType,
        {{ to_float('daysopen') }} AS daysOpen,
        CAST(entity AS STRING) AS entity,
        {{ to_float('exchangerate') }} AS exchangeRate,
        {{ to_float('foreignpaymentamountunused') }} AS foreignPaymentAmountUnused,
        {{ to_float('foreignpaymentamountused') }} AS foreignPaymentAmountUsed,
        {{ to_float('foreignpaymentamountusednopost') }} AS foreignPaymentAmountUsedNoPost,
        {{ to_float('foreigntotal') }} AS foreignTotal,
        CAST(id AS STRING) AS id,
        CASE WHEN LOWER(TRIM(CAST(includeinforecast AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(includeinforecast AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS includeInForecast,
        CASE WHEN LOWER(TRIM(CAST(intercoadj AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(intercoadj AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS intercoAdj,
        CASE WHEN LOWER(TRIM(CAST(isfinchrg AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isfinchrg AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isFinChrg,
        CASE WHEN LOWER(TRIM(CAST(isintransitpayment AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isintransitpayment AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isInTransitPayment,
        CASE WHEN LOWER(TRIM(CAST(isreversal AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isreversal AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isReversal,
        CAST(lastmodifiedby AS STRING) AS lastModifiedBy,
        {{ convert_yyyymmddhhmmss('lastmodifieddate') }} AS lastModifiedDate,
        CAST(links AS STRING) AS links,
        CASE WHEN LOWER(TRIM(CAST(memorized AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(memorized AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS memorized,
        CASE WHEN LOWER(TRIM(CAST(mergedintonewarrangements AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(mergedintonewarrangements AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS mergedIntoNewArrangements,
        CASE WHEN LOWER(TRIM(CAST(needsbill AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(needsbill AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS needsBill,
        CAST(nexus AS STRING) AS nexus,
        CAST(number AS STRING) AS number,
        CAST(openingbalancetransaction AS STRING) AS openingBalanceTransaction,
        CASE WHEN LOWER(TRIM(CAST(ordpicked AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(ordpicked AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS ordPicked,
        CAST(otherrefnum AS STRING) AS otherRefNum,
        CASE WHEN LOWER(TRIM(CAST(paymenthold AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(paymenthold AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS paymentHold,
        CASE WHEN LOWER(TRIM(CAST(posting AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(posting AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS posting,
        CAST(postingperiod AS STRING) AS postingPeriod,
        {{ convert_yyyymmddhhmmss('prevdate') }} AS prevDate,
        CASE WHEN LOWER(TRIM(CAST(printedpickingticket AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(printedpickingticket AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS printedPickingTicket,
        CAST(recordtype AS STRING) AS recordType,
        CAST(status AS STRING) AS status,
        CASE WHEN LOWER(TRIM(CAST(tobeemailed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(tobeemailed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBeEmailed,
        CASE WHEN LOWER(TRIM(CAST(tobefaxed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE

            WHEN LOWER(TRIM(CAST(tobefaxed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBeFaxed,
        CASE WHEN LOWER(TRIM(CAST(tobeprinted AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(tobeprinted AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBePrinted,
        {{ convert_yyyymmddhhmmss('trandate') }} AS tranDate,
        CAST(trandisplayname AS STRING) AS tranDisplayName,
        CAST(tranid AS STRING) AS tranId,
        CAST(transactionnumber AS STRING) AS transactionNumber,
        CAST(type AS STRING) AS type,
        CAST(typebaseddocumentnumber AS STRING) AS typeBasedDocumentNumber,
        CASE WHEN LOWER(TRIM(CAST(userevenuearrangement AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(userevenuearrangement AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS useRevenueArrangement,
        CASE WHEN LOWER(TRIM(CAST(visibletocustomer AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(visibletocustomer AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS visibleToCustomer,
        CASE WHEN LOWER(TRIM(CAST(void AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(void AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS void,
        CASE WHEN LOWER(TRIM(CAST(voided AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(voided AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS voided,
        CAST(memo AS STRING) AS memo,
        CAST(otherrefnum AS STRING) AS otherRefNum_raw,
        CAST(paymentmethod AS STRING) AS paymentMethod

    FROM {{ source('bronze','netsuite_payment') }}
)
SELECT * FROM source_data


{% if is_incremental() %}
WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}
