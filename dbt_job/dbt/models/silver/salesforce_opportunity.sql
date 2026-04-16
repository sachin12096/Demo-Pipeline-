{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        -- core identifiers & flags
        CAST(Id AS STRING) AS id,
        CASE WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isDeleted,
        CAST(AccountId AS STRING) AS accountId,
        CAST(RecordTypeId AS STRING) AS recordTypeId,
        CASE WHEN LOWER(CAST(IsPrivate AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(IsPrivate AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isPrivate,
        CAST(Name AS STRING) AS name,
        CAST(Description AS STRING) AS description,
        CAST(StageName AS STRING) AS stageName,

        -- numeric / currency fields
        {{ to_float('Amount') }} AS amount,
        {{ to_float('Probability') }} AS probability,
        {{ to_float('ExpectedRevenue') }} AS expectedRevenue,
        {{ to_float('TotalOpportunityQuantity') }} AS totalOpportunityQuantity,

        -- dates / types / relations
        {{ convert_yyyymmddhhmmss('CloseDate') }} AS closeDate,
        CAST(Type AS STRING) AS type,
        CAST(NextStep AS STRING) AS nextStep,
        CASE WHEN LOWER(CAST(IsClosed AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(IsClosed AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isClosed,
        CASE WHEN LOWER(CAST(IsWon AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(IsWon AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isWon,
        CAST(ForecastCategory AS STRING) AS forecastCategory,
        CAST(ForecastCategoryName AS STRING) AS forecastCategoryName,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,
        CAST(CampaignId AS STRING) AS campaignId,
        CASE WHEN LOWER(CAST(HasOpportunityLineItem AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(HasOpportunityLineItem AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS hasOpportunityLineItem,
        CAST(Pricebook2Id AS STRING) AS pricebook2Id,
        CAST(OwnerId AS STRING) AS ownerId,

        -- audit / created / modified
        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        {{ to_bigint('AgeInDays') }} AS ageInDays,
        CAST(CreatedById AS STRING) AS createdById,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,
        {{ convert_yyyymmddhhmmss('LastActivityDate') }} AS lastActivityDate,
        {{ to_bigint('LastActivityInDays') }} AS lastActivityInDays,
        {{ to_bigint('PushCount') }} AS pushCount,
        {{ convert_yyyymmddhhmmss('LastStageChangeDate') }} AS lastStageChangeDate,
        {{ to_bigint('LastStageChangeInDays') }} AS lastStageChangeInDays,
        CAST(FiscalQuarter AS STRING) AS fiscalQuarter,
        {{ to_bigint('FiscalYear') }} AS fiscalYear,
        CAST(Fiscal AS STRING) AS fiscal,
        CAST(ContactId AS STRING) AS contactId,
        {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
        {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,
        CAST(PartnerAccountId AS STRING) AS partnerAccountId,
        CAST(SyncedQuoteId AS STRING) AS syncedQuoteId,
        CAST(ContractId AS STRING) AS contractId,
        CASE WHEN LOWER(CAST(HasOpenActivity AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(HasOpenActivity AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS hasOpenActivity,
        CASE WHEN LOWER(CAST(HasOverdueTask AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(HasOverdueTask AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS hasOverdueTask,
        CAST(LastAmountChangedHistoryId AS STRING) AS lastAmountChangedHistoryId,
        CAST(LastCloseDateChangedHistoryId AS STRING) AS lastCloseDateChangedHistoryId,
        CASE WHEN LOWER(CAST(IsPriorityRecord AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(IsPriorityRecord AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS isPriorityRecord,

        -- representative set of custom __c fields converted to C
        CASE WHEN LOWER(CAST(Budget_Confirmed__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Budget_Confirmed__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS budgetConfirmedC,

        CASE WHEN LOWER(CAST(Discovery_Completed__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Discovery_Completed__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS discoveryCompletedC,

        CASE WHEN LOWER(CAST(ROI_Analysis_Completed__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(ROI_Analysis_Completed__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS roiAnalysisCompletedC,

        CAST(Lost_Reason_Picklist__c AS STRING) AS lostReasonPicklistC,
        CAST(Position__c AS STRING) AS positionC,
        CAST(Advertiser__c AS STRING) AS advertiserC,
        CAST(Manufacturer_Ad_Code__c AS STRING) AS manufacturerAdCodeC,
        CAST(Lost_Reason_Description__c AS STRING) AS lostReasonDescriptionC,
        CAST(Journal_Product_2__c AS STRING) AS journalProduct2C,
        CAST(Format__c AS STRING) AS formatC,
        CASE WHEN LOWER(CAST(Create_Invoice__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Create_Invoice__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS createInvoiceC,
        CAST(Creative__c AS STRING) AS creativeC,
        CAST(Other_Lead_Source__c AS STRING) AS otherLeadSourceC,
        CAST(Revenue_Center__c AS STRING) AS revenueCenterC,
        CAST(Pharmaceutical_Brands__c AS STRING) AS pharmaceuticalBrandsC,
        CAST(SubProduct__c AS STRING) AS subProductC,

        -- date-like custom fields
        {{ convert_yyyymmddhhmmss('Issue_Date_Internal_Format_2__c') }} AS issueDateInternalFormat2C,
        {{ convert_yyyymmddhhmmss('Issue_Date_Internal_Format__c') }} AS issueDateInternalFormatC,
        CAST(Issue_Dates__c AS STRING) AS issueDatesC,

        -- numeric / money custom fields
        {{ to_float('Frequency_billed__c') }} AS frequencyBilledC,
        CAST(Final_Instructions__c AS STRING) AS finalInstructionsC,
        CAST(PO__c AS STRING) AS poC,
        CAST(Ad_Unit__c AS STRING) AS adUnitC,
        CAST(Invoice_Description__c AS STRING) AS invoiceDescriptionC,
        {{ to_float('Ad_Sales_Amount__c') }} AS adSalesAmountC,
        {{ to_float('Quota_Amount__c') }} AS quotaAmountC,
        {{ to_bigint('Checking_Copies__c') }} AS checkingCopiesC,
        {{ to_float('Sum__c') }} AS sumC,
        CASE WHEN LOWER(CAST(US_Only_Campaign__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(US_Only_Campaign__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS usOnlyCampaignC,

        CAST(Custom_Program_Type__c AS STRING) AS customProgramTypeC,
        CAST(Production_Notes__c AS STRING) AS productionNotesC,
        CAST(Invoice__c AS STRING) AS invoiceC,
        {{ convert_yyyymmddhhmmss('Invoice_Date__c') }} AS invoiceDateC,
        CASE WHEN LOWER(CAST(Ready_for_billing__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Ready_for_billing__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS readyForBillingC,

        -- ASCO / invoice / allocation fields
        CAST(ASCO_Customer_ID__c AS STRING) AS ascoCustomerIDC,
        CAST(ASCO_Customer_Name__c AS STRING) AS ascoCustomerNameC,
        CAST(Publication_ASCO_Code__c AS STRING) AS publicationAscoCodeC,
        CAST(Revenue_ASCO_Code__c AS STRING) AS revenueAscoCodeC,
        CAST(Sub_Account_ASCO_Code__c AS STRING) AS subAccountAscoCodeC,
        CASE WHEN LOWER(CAST(Cost_matches_IO__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Cost_matches_IO__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS costMatchesIoC,
        CAST(Insertion_Order__c AS STRING) AS insertionOrderC,
        {{ to_bigint('Number_of_Pages__c') }} AS numberOfPagesC,
        CASE WHEN LOWER(CAST(Invoice_Locked_2__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Invoice_Locked_2__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS invoiceLocked2C,

        CAST(Brand_Indication__c AS STRING) AS brandIndicationC,
        {{ convert_yyyymmddhhmmss('Fiscal_Period_Issue_Date__c') }} AS fiscalPeriodIssueDateC,
        CAST(Project_Code_ASCO_Code__c AS STRING) AS projectCodeAscoCodeC,
        CAST(Credit_Requested_for__c AS STRING) AS creditRequestedForC,
        CAST(Credit_applied_to__c AS STRING) AS creditAppliedToC,
        CASE WHEN LOWER(CAST(Quote_not_required__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Quote_not_required__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS quoteNotRequiredC,
        {{ convert_yyyymmddhhmmss('Calendar_Issue_Date__c') }} AS calendarIssueDateC,
        {{ to_bigint('Production_Page_Count__c') }} AS productionPageCountC,
        {{ to_bigint('Page_Count_for_frequency__c') }} AS pageCountForFrequencyC,
        CAST(Guaranteed_Frequency_Text__c AS STRING) AS guaranteedFrequencyTextC,
        {{ to_bigint('Issue_Date_Year__c') }} AS issueDateYearC,
        CAST(Payment_Status__c AS STRING) AS paymentStatusC,

        -- CPM / impressions / quantities
        {{ to_float('Delivered_CPM_units__c') }} AS deliveredCpmUnitsC,
        {{ to_float('Purchased_CPM_units__c') }} AS purchasedCpmUnitsC,
        {{ to_float('CPM_Invoice_Adjustment__c') }} AS cpmInvoiceAdjustmentC,
        {{ to_float('Purchased_CPM_Price__c') }} AS purchasedCpmPriceC,

        CAST(Project_Manager__c AS STRING) AS projectManagerC,
        CAST(Project_Title__c AS STRING) AS projectTitleC,
        CAST(Contract__c AS STRING) AS contractC,
        {{ convert_yyyymmddhhmmss('Project_Date__c') }} AS projectDateC,
        CAST(Media__c AS STRING) AS mediaC,
        CAST(Project_Details__c AS STRING) AS projectDetailsC,
        {{ convert_yyyymmddhhmmss('Date__c') }} AS dateC,
        CAST(Frequency_Bills_Comments__c AS STRING) AS frequencyBillsCommentsC,
        CAST(Task_Code_ASCO_Code__c AS STRING) AS taskCodeAscoCodeC,
        {{ to_float('Delivered_Amount__c') }} AS deliveredAmountC,
        {{ to_float('Contracted_Amount__c') }} AS contractedAmountC,
        CAST(Therapeutic_Area__c AS STRING) AS therapeuticAreaC,
        {{ to_float('Total_Amount_Grant_Approved__c') }} AS totalAmountGrantApprovedC,
        {{ convert_yyyymmddhhmmss('Target_Submission_Date__c') }} AS targetSubmissionDateC,
        {{ to_float('Budget__c') }} AS budgetC,
        {{ to_float('Total_Amount_Awaiting_Approval__c') }} AS totalAmountAwaitingApprovalC,
        {{ to_bigint('Total_Number_of_Grants__c') }} AS totalNumberOfGrantsC,

        -- product / channel booleans
        CAST(Digital_SubProduct__c AS STRING) AS digitalSubProductC,
        CASE WHEN LOWER(CAST(Digital__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Digital__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS digitalC,
        CASE WHEN LOWER(CAST(Joint_Provider_Agreement_Received__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Joint_Provider_Agreement_Received__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS jointProviderAgreementReceivedC,
        CAST(Live_SubProduct__c AS STRING) AS liveSubProductC,
        CASE WHEN LOWER(CAST(Live__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Live__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS liveC,
        CASE WHEN LOWER(CAST(Non_certified_resource_materials__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Non_certified_resource_materials__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS nonCertifiedResourceMaterialsC,
        CAST(Other__c AS STRING) AS otherC,
        CAST(Print_SubProduct__c AS STRING) AS printSubProductC,
        CASE WHEN LOWER(CAST(Print__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Print__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS printC,

        -- allocation / delivery metrics (sample; many more fields exist)
        CAST(Journal_Allocation__c AS STRING) AS journalAllocationC,
        CAST(Joint_Provider_Agreement_Number__c AS STRING) AS jointProviderAgreementNumberC,
        {{ convert_yyyymmddhhmmss('Notification_Date__c') }} AS notificationDateC,
        {{ to_float('Impressions__c') }} AS impressionsC,
        {{ to_float('Service_Fee_Paid_to_Accreditor__c') }} AS serviceFeePaidToAccreditorC,
        {{ convert_yyyymmddhhmmss('Date_of_Payment_to_Accreditor__c') }} AS dateOfPaymentToAccreditorC,
        CAST(Check_Number__c AS STRING) AS checkNumberC,
        {{ to_float('Royalty__c') }} AS royaltyC,
        CAST(Forecast__c AS STRING) AS forecastC,
        {{ to_float('Roll_Over_Impressions__c') }} AS rollOverImpressionsC,
        {{ to_float('CPM__c') }} AS cpmC,
        {{ to_float('Sum_of_Impressions__c') }} AS sumOfImpressionsC,

        -- activity / email allocation fields (representative)
        CAST(Activity_Type__c AS STRING) AS activityTypeC,
        CAST(Activity_Type_Long_Name__c AS STRING) AS activityTypeLongNameC,
        CASE WHEN LOWER(CAST(Paid_del__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Paid_del__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS paidDelC,
        {{ convert_yyyymmddhhmmss('Activity_Kick_Off_Start_Date__c') }} AS activityKickOffStartDateC,
        CAST(Ad_Type__c AS STRING) AS adTypeC,
        CAST(Materials_Contact__c AS STRING) AS materialsContactC,
        CAST(Format_Type__c AS STRING) AS formatTypeC,
        CAST(Kickoff_Email__c AS STRING) AS kickoffEmailC,

        -- many billing/allocation totals & delivered/billable variants:
        {{ to_float('DeliveredAmount__c') }} AS deliveredAmountTotalC,
        {{ to_float('Monthy_Amount__c') }} AS monthyAmountC,
        {{ to_float('BillableAmount__c') }} AS billableAmountC,
        {{ to_float('DeliveredAmount__c') }} AS deliveredAmountDupC,

        -- identifying & project metadata
        CAST(Project_Code__c AS STRING) AS projectCodeC,
        CAST(Autonumber__c AS STRING) AS autonumberC,
        CAST(Parent_Opportunity_Id__c AS STRING) AS parentOpportunityIdC,
        CAST(Products__c AS STRING) AS productsC,
        CAST(Ad_Size__c AS STRING) AS adSizeC,
        CAST(ADA_Account_Rep__c AS STRING) AS adaAccountRepC,
        CAST(ADA_Account_Rep_from_Advertiser__c AS STRING) AS adaAccountRepFromAdvertiserC,
        CAST(Issue_Date_Month__c AS STRING) AS issueDateMonthC,
        CAST(Issue_Date_Quarter__c AS STRING) AS issueDateQuarterC,
        CAST(Class__c AS STRING) AS classC,
        CAST(JCO_Class__c AS STRING) AS jcoClassC,
        CAST(HCP_Level_Data__c AS STRING) AS hcpLevelDataC,
        CAST(Business_Type__c AS STRING) AS businessTypeC,
        CASE WHEN LOWER(CAST(Inventory_Scheduled__c AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(Inventory_Scheduled__c AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS inventoryScheduledC,
        CAST(Opp_NUM__c AS STRING) AS oppNumC,
        CAST(SalesLoft1__Most_Recent_Cadence_Name__c AS STRING) AS salesLoft1MostRecentCadenceNameC,
        CAST(SalesLoft1__Primary_Contact__c AS STRING) AS salesLoft1PrimaryContactC,
        CAST(Lead_Source_Year__c AS STRING) AS leadSourceYearC,
        CAST(Indirect_Sales_Rep__c AS STRING) AS indirectSalesRepC,
        CAST(Ad_Status_Print__c AS STRING) AS adStatusPrintC,
        CAST(Ad_Status_Digital__c AS STRING) AS adStatusDigitalC,
        CAST(Ad_Status_Event__c AS STRING) AS adStatusEventC,
        CAST(Premium_Position__c AS STRING) AS premiumPositionC,
        {{ convert_yyyymmddhhmmss('Rev_End_Date__c') }} AS revEndDateC,

        -- final handful + raw fallback
        CAST(Net_Terms__c AS STRING) AS netTermsC,
        CAST(DB_Competitor__c AS STRING) AS dbCompetitorC,
        CAST(Month_Name__c AS STRING) AS monthNameC,
        CAST(Execution_Month__c AS STRING) AS executionMonthC,
        {{ convert_yyyymmddhhmmss('Billing_Start_Date__c') }} AS billingStartDateC,
        CAST(Primary_Contact__c AS STRING) AS primaryContactC,
        CAST(Primary_Contact_email__c AS STRING) AS primaryContactEmailC,
        CAST(Primary_Contact_phone__c AS STRING) AS primaryContactPhoneC,
        CAST(Opportunity_Unique_ID__c AS STRING) AS opportunityUniqueIdC,
        CAST(Opportunity_ID_18__c AS STRING) AS opportunityId18C,
        CAST(Stage_Category__c AS STRING) AS stageCategoryC,
        CAST(Revenue_Center_Code__c AS STRING) AS revenueCenterCodeC,
        CAST(Single_Use_Opp_Field__c AS STRING) AS singleUseOppFieldC,
        CAST(Partner_Account__c AS STRING) AS partnerAccountC

    FROM {{ source('bronze', 'salesforce_opportunity') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}