{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        -- 1 - identifiers & core
        CAST(Id AS STRING) AS id,
        CASE
            WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isDeleted,
        CAST(MasterRecordId AS STRING) AS masterRecordId,
        CAST(Name AS STRING) AS name,
        CAST(Type AS STRING) AS type,
        CAST(RecordTypeId AS STRING) AS recordTypeId,
        CAST(ParentId AS STRING) AS parentId,

        -- 2 - billing address
        CAST(BillingStreet AS STRING) AS billingStreet,
        CAST(BillingCity AS STRING) AS billingCity,
        CAST(BillingState AS STRING) AS billingState,
        CAST(BillingPostalCode AS STRING) AS billingPostalCode,
        CAST(BillingCountry AS STRING) AS billingCountry,
        {{ to_float('BillingLatitude') }} AS billingLatitude,
        {{ to_float('BillingLongitude') }} AS billingLongitude,
        CAST(BillingGeocodeAccuracy AS STRING) AS billingGeocodeAccuracy,
        CAST(BillingAddress AS STRING) AS billingAddress,

        -- 3 - shipping address
        CAST(ShippingStreet AS STRING) AS shippingStreet,
        CAST(ShippingCity AS STRING) AS shippingCity,
        CAST(ShippingState AS STRING) AS shippingState,
        CAST(ShippingPostalCode AS STRING) AS shippingPostalCode,
        CAST(ShippingCountry AS STRING) AS shippingCountry,
        {{ to_float('ShippingLatitude') }} AS shippingLatitude,
        {{ to_float('ShippingLongitude') }} AS shippingLongitude,
        CAST(ShippingGeocodeAccuracy AS STRING) AS shippingGeocodeAccuracy,
        CAST(ShippingAddress AS STRING) AS shippingAddress,

        -- 4 - contact / basic fields
        CAST(Phone AS STRING) AS phone,
        CAST(Fax AS STRING) AS fax,
        CAST(AccountNumber AS STRING) AS accountNumber,
        CAST(Website AS STRING) AS website,
        CAST(PhotoUrl AS STRING) AS photoUrl,
        CAST(Sic AS STRING) AS sic,
        CAST(Industry AS STRING) AS industry,
        {{ to_float('AnnualRevenue') }} AS annualRevenue,
        {{ to_bigint('NumberOfEmployees') }} AS numberOfEmployees,
        CAST(Ownership AS STRING) AS ownership,
        CAST(TickerSymbol AS STRING) AS tickerSymbol,
        CAST(Description AS STRING) AS description,
        CAST(Rating AS STRING) AS rating,
        CAST(Site AS STRING) AS site,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,
        CAST(OwnerId AS STRING) AS ownerId,

        -- 5 - audit / timestamps
        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        CAST(CreatedById AS STRING) AS createdById,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,
        {{ convert_yyyymmddhhmmss('LastActivityDate') }} AS lastActivityDate,
        {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
        {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,

        -- 6 - misc / identifiers
        CAST(SourceSystemIdentifier AS STRING) AS sourceSystemIdentifier,
        CASE
            WHEN LOWER(CAST(IsPartner AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsPartner AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isPartner,
        CAST(ChannelProgramName AS STRING) AS channelProgramName,
        CAST(ChannelProgramLevelName AS STRING) AS channelProgramLevelName,
        CAST(Jigsaw AS STRING) AS jigsaw,
        CAST(JigsawCompanyId AS STRING) AS jigsawCompanyId,
        CAST(AccountSource AS STRING) AS accountSource,
        CAST(SicDesc AS STRING) AS sicDesc,
        CAST(OperatingHoursId AS STRING) AS operatingHoursId,
        CASE
            WHEN LOWER(CAST(IsPriorityRecord AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsPriorityRecord AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isPriorityRecord,

        CAST(ASCO_Customer_ID__c AS STRING) AS ascoCustomerIDC,
        CAST(ASCO_Customer_Name__c AS STRING) AS ascoCustomerNameC,
        CAST(Guaranteed_Frequency__c AS STRING) AS guaranteedFrequencyC,
        {{ to_float('Total_Credit_Memo_Balance__c') }} AS totalCreditMemoBalanceC,
        CAST(Payment_Status__c AS STRING) AS paymentStatusC,
        CAST(of_Delinquency_Invoices__c AS STRING) AS ofDelinquencyInvoicesC,
        {{ to_float('Net_Payment_Days__c') }} AS netPaymentDaysC,
        CAST(Version__c AS STRING) AS versionC,
        CAST(Reconciliation_Terms__c AS STRING) AS reconciliationTermsC,
        CAST(Next_Version__c AS STRING) AS nextVersionC,
        CAST(Stament_File_Name__c AS STRING) AS stamentFileNameC,
        CAST(Statement_Version__c AS STRING) AS statementVersionC,
        CAST(Statement_Next_Version__c AS STRING) AS statementNextVersionC,
        CAST(ASCO_Account__c AS STRING) AS ascoAccountC,
        CAST(MSA__c AS STRING) AS msaC,
        {{ convert_yyyymmddhhmmss('MSA_End_Date__c') }} AS msaEndDateC,
        CASE WHEN LOWER(CAST(ADA_HSP_Shared__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(ADA_HSP_Shared__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS adaHspSharedC,
        CAST(Industry_Contact_type__c AS STRING) AS industryContactTypeC,
        CAST(ADA_ID__c AS STRING) AS adaIdC,
        CAST(ADA_Account__c AS STRING) AS adaAccountC,
        CAST(Account_ID_18__c AS STRING) AS accountId18C,
        CAST(HBSIDE_Portfolio_Rep__c AS STRING) AS hbsidePortfolioRepC,
        CAST(Legacy_CRM_ID_ADA__c AS STRING) AS legacyCrmIdAdaC,
        CAST(Legacy_CRM_ID_Dental__c AS STRING) AS legacyCrmIdDentalC,
        CAST(Legacy_CRM_ID_Vision__c AS STRING) AS legacyCrmIdVisionC,
        CAST(Legacy_CRM_ID_Digitel__c AS STRING) AS legacyCrmIdDigitelC,
        CAST(Legacy_CRM_ID_LBCM__c AS STRING) AS legacyCrmIdLbcmC,
        CAST(Account_Status_ADA__c AS STRING) AS accountStatusAdaC,
        CAST(Account_Status_APN__c AS STRING) AS accountStatusApnC,
        CAST(Account_Status_Ad__c AS STRING) AS accountStatusAdC,
        CAST(Account_Status_Associations_Societies__c AS STRING) AS accountStatusAssociationsSocietiesC,
        CAST(Account_Status_Dental__c AS STRING) AS accountStatusDentalC,
        CAST(Account_Status_Hospitals_Life_Science__c AS STRING) AS accountStatusHospitalsLifeScienceC,
        CAST(Account_Status_Oncology__c AS STRING) AS accountStatusOncologyC,
        CAST(Account_Status_Vision__c AS STRING) AS accountStatusVisionC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_ADA__c') }} AS lastCloseWonDateAdaC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_APN__c') }} AS lastCloseWonDateApnC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Ad_Sales__c') }} AS lastCloseWonDateAdSalesC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Associations_Socie__c') }} AS lastCloseWonDateAssociationsSocieC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Dental__c') }} AS lastCloseWonDateDentalC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Hospitals_Life_Sci__c') }} AS lastCloseWonDateHospitalsLifeSciC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Oncology__c') }} AS lastCloseWonDateOncologyC,
        {{ convert_yyyymmddhhmmss('Last_Close_Won_Date_Vision__c') }} AS lastCloseWonDateVisionC,
        CAST(Legacy_CRM_ID_LCBM__c AS STRING) AS legacyCrmIdLcbmC,
        CASE WHEN LOWER(CAST(SalesLoft1__Active_Account__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(SalesLoft1__Active_Account__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS salesLoft1ActiveAccountC,
        CAST(SalesLoft1__SalesLoft_Domain__c AS STRING) AS salesLoft1SalesLoftDomainC,
        CAST(LinkedIn_URL__c AS STRING) AS linkedInUrlC,
        CASE WHEN LOWER(CAST(Synced_To_NetSuite__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Synced_To_NetSuite__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS syncedToNetSuiteC,
        CAST(Website_2__c AS STRING) AS website2C,
        CAST(ABM_Campaign__c AS STRING) AS abmCampaignC,
        {{ to_float('Total_Account_Spend_to_Date__c') }} AS totalAccountSpendToDateC,
        CAST(Region__c AS STRING) AS regionC,
        CASE WHEN LOWER(CAST(Key_Account__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Key_Account__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS keyAccountC,
        CAST(Currency_Used__c AS STRING) AS currencyUsedC,
        CAST(Brands_that_account_advertises__c AS STRING) AS brandsThatAccountAdvertisesC,
        CAST(Archived_Status_and_Reason__c AS STRING) AS archivedStatusAndReasonC,
        CAST(Recent_Contact_Notes__c AS STRING) AS recentContactNotesC,
        CAST(UK_Revenue_Center__c AS STRING) AS ukRevenueCenterC,
        CAST(Account_Notes__c AS STRING) AS accountNotesC,
        CAST(Sales_Rep_ID_IDH__c AS STRING) AS salesRepIdIdhC,
        CAST(Sales_Rep_CDEW__c AS STRING) AS salesRepCdewC,
        CAST(Sales_Rep_IDT__c AS STRING) AS salesRepIdtC,
        CAST(Sales_Rep_CCED__c AS STRING) AS salesRepCcedC,
        {{ to_float('Days_Since_Last_Completed_Activity__c') }} AS daysSinceLastCompletedActivityC,
        CASE WHEN LOWER(CAST(Neglected_Accounts__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Neglected_Accounts__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS neglectedAccountsC,
        {{ to_bigint('Account_Count__c') }} AS accountCountC,
        CAST(Current_MSA__c AS STRING) AS currentMsaC,
        {{ convert_yyyymmddhhmmss('MSA_Expiration__c') }} AS msaExpirationC,
        {{ to_float('Amount_Won_in_Previous_12_Months_2__c') }} AS amountWonInPrevious12Months2C,
        {{ to_float('EU_Amount_Won_in_Prev_12_Months__c') }} AS euAmountWonInPrev12MonthsC,
        CAST(Single_Use_Account_Field__c AS STRING) AS singleUseAccountFieldC,
        CASE WHEN LOWER(CAST(Is_Pardot_Form__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Is_Pardot_Form__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isPardotFormC,
        CAST(Form_Name__c AS STRING) AS formNameC,
        CASE
            WHEN LOWER(CAST(Is_Advertiser__c AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(Is_Advertiser__c AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isAdvertiserC,

        CASE
            WHEN LOWER(CAST(Is_Agency__c AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(Is_Agency__c AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isAgencyC,

        CASE
            WHEN LOWER(CAST(Is_Partner__c AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(Is_Partner__c AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isPartnerC


    FROM {{ source('bronze', 'salesforce_account') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}