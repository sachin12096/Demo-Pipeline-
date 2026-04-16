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
        CAST(billingaddress AS STRING) AS billingAddress,
        CAST(billingstatus AS STRING) AS billingStatus,
        {{ convert_yyyymmddhhmmss('closedate') }} AS closeDate,
        CAST(createdby AS STRING) AS createdBy,
        {{ convert_yyyymmddhhmmss('createddate') }} AS createdDate,
        CAST(createdfrommerge AS STRING) AS createdFromMerge,
        CAST(currency AS STRING) AS currency,
        CASE WHEN LOWER(TRIM(CAST(custbody_15699_exclude_from_ep_process AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_15699_exclude_from_ep_process AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbody15699ExcludeFromEpProcess,

        CASE WHEN LOWER(TRIM(CAST(custbody_mk_bcmmultipleemail AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_mk_bcmmultipleemail AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodyMkBcmMultipleEmail,

        {{ convert_yyyymmddhhmmss('custbody_report_timestamp') }} AS custbodyReportTimestamp,
        CAST(custbody_scs_first_name AS STRING) AS custbodyScsFirstName,
        CAST(custbody_scs_invoice_email AS STRING) AS custbodyScsInvoiceEmail,

        CASE WHEN LOWER(TRIM(CAST(custbody_scs_invoice_grouping_add_subs AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_scs_invoice_grouping_add_subs AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodyScsInvoiceGroupingAddSubs,

        CAST(custbody_scs_last_name AS STRING) AS custbodyScsLastName,
        CASE WHEN LOWER(TRIM(CAST(custbody_scs_memo_searchable AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_scs_memo_searchable AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodyScsMemoSearchable,

        CAST(custbody_scs_opportunitynumber AS STRING) AS custbodyScsOpportunityNumber,
        CASE WHEN LOWER(TRIM(CAST(custbody_scs_todelete AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_scs_todelete AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodyScsToDelete,
        CASE WHEN LOWER(TRIM(CAST(custbody_sii_article_61d AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_sii_article_61d AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySiiArticle61d,
        CASE WHEN LOWER(TRIM(CAST(custbody_sii_article_72_73 AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_sii_article_72_73 AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySiiArticle72_73,
        CASE WHEN LOWER(TRIM(CAST(custbody_sii_is_third_party AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_sii_is_third_party AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySiiIsThirdParty,
        CASE WHEN LOWER(TRIM(CAST(custbody_sii_not_reported_in_time AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_sii_not_reported_in_time AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySiiNotReportedInTime,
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
        CAST(custbody_ss_external_id AS STRING) AS custbodySsExternalId,
        CAST(custbody_ss_external_number AS STRING) AS custbodySsExternalNumber,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_fulfill_and_bill AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_fulfill_and_bill AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsFulfillAndBill,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_ignore_line_items AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_ignore_line_items AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsIgnoreLineItems,
        CAST(custbody_ss_sf_invoice_export_id AS STRING) AS custbodySsSfInvoiceExportId,
        CASE WHEN LOWER(TRIM(CAST(custbody_ss_sf_invoice_export_success AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(custbody_ss_sf_invoice_export_success AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS custbodySsSfInvoiceExportSuccess,
        CAST(custbody_ss_source AS STRING) AS custbodySsSource,
        {{ to_float('custbody_ss_total') }} AS custbodySsTotal,
        {{ to_float('custbody_stc_amount_after_discount') }} AS custbodyStcAmountAfterDiscount,
        {{ to_float('custbody_stc_tax_after_discount') }} AS custbodyStcTaxAfterDiscount,
        {{ to_float('custbody_stc_total_after_discount') }} AS custbodyStcTotalAfterDiscount,
        CAST(customform AS STRING) AS customForm,
        CAST(customtype AS STRING) AS customType,
        {{ to_float('daysopen') }} AS daysOpen,
        {{ to_float('daysoverduesearch') }} AS daysOverdueSearch,
        {{ convert_yyyymmddhhmmss('duedate') }} AS dueDate,
        CAST(email AS STRING) AS email,
        CAST(employee AS STRING) AS employee,
        CAST(entity AS STRING) AS entity,
        {{ to_float('estgrossprofit') }} AS estGrossProfit,
        {{ to_float('estgrossprofitpercent') }} AS estGrossProfitPercent,
        {{ to_float('exchangerate') }} AS exchangeRate,
        {{ to_float('foreignamountpaid') }} AS foreignAmountPaid,
        {{ to_float('foreignamountunpaid') }} AS foreignAmountUnpaid,
        {{ to_float('foreigntotal') }} AS foreignTotal,
        CASE WHEN LOWER(TRIM(CAST(forinvoicegrouping AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(forinvoicegrouping AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS forInvoiceGrouping,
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
        CASE WHEN LOWER(TRIM(CAST(isreversal AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(isreversal AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isReversal,
        CAST(lastmodifiedby AS STRING) AS lastModifiedBy,
        {{ convert_yyyymmddhhmmss('lastmodifieddate') }} AS lastModifiedDate,
        CAST(links AS STRING) AS links,
        CAST(memo AS STRING) AS memo,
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
        CASE WHEN LOWER(TRIM(CAST(shipcomplete AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(shipcomplete AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS shipComplete,
        {{ convert_yyyymmddhhmmss('shipdate') }} AS shipDate,
        CAST(shippingaddress AS STRING) AS shippingAddress,
        CAST(status AS STRING) AS status,
        CAST(terms AS STRING) AS terms,
        CASE WHEN LOWER(TRIM(CAST(tobeemailed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(tobeemailed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBeEmailed,
        CASE WHEN LOWER(TRIM(CAST(tobefaxed AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(tobefaxed AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBeFaxed,
        CASE WHEN LOWER(TRIM(CAST(tobeprinted AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(tobeprinted AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS toBePrinted,
        {{ to_float('totalcostestimate') }} AS totalCostEstimate,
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
           ELSE NULL END AS voided
    FROM {{ source('bronze', 'netsuite_invoice') }}
)

SELECT * FROM source_data



{% if is_incremental() %}
    WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}