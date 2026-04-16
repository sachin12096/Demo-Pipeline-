{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}


WITH source_data AS (

    SELECT
        CAST(Id AS STRING) AS id,
        CAST(Username AS STRING) AS username,
        CAST(Name AS STRING) AS name,
        CAST(FirstName AS STRING) AS firstName,
        CAST(MiddleName AS STRING) AS middleName,
        CAST(LastName AS STRING) AS lastName,
        CAST(Suffix AS STRING) AS suffix,
        CAST(Alias AS STRING) AS alias,
        CAST(CommunityNickname AS STRING) AS communityNickname,

        CAST(CompanyName AS STRING) AS companyName,
        CAST(Division AS STRING) AS division,
        CAST(Department AS STRING) AS department,
        CAST(Title AS STRING) AS title,
        CAST(ProfileId AS STRING) AS profileId,
        CAST(UserRoleId AS STRING) AS userRoleId,
        CAST(ManagerId AS STRING) AS managerId,
        CAST(DelegatedApproverId AS STRING) AS delegatedApproverId,
        CAST(CreatedById AS STRING) AS createdById,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,

        CAST(Email AS STRING) AS email,
        CAST(SenderEmail AS STRING) AS senderEmail,
        CAST(Phone AS STRING) AS phone,
        CAST(Fax AS STRING) AS fax,
        CAST(MobilePhone AS STRING) AS mobilePhone,
        CAST(Street AS STRING) AS street,
        CAST(City AS STRING) AS city,
        CAST(State AS STRING) AS state,
        CAST(PostalCode AS STRING) AS postalCode,
        CAST(Country AS STRING) AS country,
        {{ to_float('Latitude') }} AS latitude,
        {{ to_float('Longitude') }} AS longitude,
        CAST(GeocodeAccuracy AS STRING) AS geocodeAccuracy,
        CAST(Address AS STRING) AS address,

        CAST(FullPhotoUrl AS STRING) AS fullPhotoUrl,
        CAST(SmallPhotoUrl AS STRING) AS smallPhotoUrl,
        CAST(MediumPhotoUrl AS STRING) AS mediumPhotoUrl,
        CAST(BannerPhotoUrl AS STRING) AS bannerPhotoUrl,
        CAST(SmallBannerPhotoUrl AS STRING) AS smallBannerPhotoUrl,
        CAST(MediumBannerPhotoUrl AS STRING) AS mediumBannerPhotoUrl,
        CAST(AboutMe AS STRING) AS aboutMe,
        CAST(EmployeeNumber AS STRING) AS employeeNumber,
        CAST(ContactId AS STRING) AS contactId,
        CAST(AccountId AS STRING) AS accountId,
        CAST(CallCenterId AS STRING) AS callCenterId,
        CAST(Extension AS STRING) AS extension,

        CAST(TimeZoneSidKey AS STRING) AS timeZoneSidKey,
        CAST(LocaleSidKey AS STRING) AS localeSidKey,
        CAST(LanguageLocaleKey AS STRING) AS languageLocaleKey,
        CAST(DefaultCurrencyIsoCode AS STRING) AS defaultCurrencyIsoCode,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,
        CAST(UserType AS STRING) AS userType,
        CAST(User_License__c AS STRING) AS userLicenseC,
        CAST(DB_Region__c AS STRING) AS dbRegionC,

        CASE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isActive,

        CASE
            WHEN LOWER(CAST(ReceivesInfoEmails AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(ReceivesInfoEmails AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS receivesInfoEmails,

        CASE
            WHEN LOWER(CAST(ReceivesAdminInfoEmails AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(ReceivesAdminInfoEmails AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS receivesAdminInfoEmails,

        CASE
            WHEN LOWER(CAST(IsPartner AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsPartner AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isPartner,

        CASE
            WHEN LOWER(CAST(IsPortalEnabled AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsPortalEnabled AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isPortalEnabled,

        CASE WHEN LOWER(CAST(UserPreferencesLightningExperiencePreferred AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(UserPreferencesLightningExperiencePreferred AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS userPreferencesLightningExperiencePreferred,

        CASE WHEN LOWER(CAST(UserPreferencesPreviewLightning AS STRING)) IN ('true','t','1') THEN TRUE
             WHEN LOWER(CAST(UserPreferencesPreviewLightning AS STRING)) IN ('false','f','0') THEN FALSE
             ELSE NULL END AS userPreferencesPreviewLightning,

        {{ convert_yyyymmddhhmmss('LastLoginDate') }} AS lastLoginDate,
        {{ convert_yyyymmddhhmmss('LastPasswordChangeDate') }} AS lastPasswordChangeDate,
        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,
        {{ convert_yyyymmddhhmmss('PasswordExpirationDate') }} AS passwordExpirationDate,
        {{ convert_yyyymmddhhmmss('SuAccessExpirationDate') }} AS suAccessExpirationDate,
        {{ convert_yyyymmddhhmmss('OfflineTrialExpirationDate') }} AS offlineTrialExpirationDate,
        {{ convert_yyyymmddhhmmss('OfflinePdaTrialExpirationDate') }} AS offlinePdaTrialExpirationDate,
        {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
        {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,

        CAST(DigestFrequency AS STRING) AS digestFrequency,

        CAST(et4ae5__Default_ET_Page__c AS STRING) AS et4ae5DefaultETPageC,
        CAST(et4ae5__Default_MID__c AS STRING) AS et4ae5DefaultMIDC,
        CAST(et4ae5__ExactTargetUsername__c AS STRING) AS et4ae5ExactTargetUsernameC,
        CAST(dfsle__Provisioned__c AS STRING) AS dfsleProvisionedC,
        CAST(dfsle__Status__c AS STRING) AS dfsleStatusC,
        CAST(X2025_Attainment__c AS STRING) AS x2025AttainmentC,

        CAST(SenderName AS STRING) AS senderName,
        CAST(Signature AS STRING) AS signature,
        CAST(StayInTouchSubject AS STRING) AS stayInTouchSubject,
        CAST(StayInTouchSignature AS STRING) AS stayInTouchSignature,
        CAST(StayInTouchNote AS STRING) AS stayInTouchNote,
        CAST(BadgeText AS STRING) AS badgeText

    FROM {{ source('bronze', 'salesforce_user') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}