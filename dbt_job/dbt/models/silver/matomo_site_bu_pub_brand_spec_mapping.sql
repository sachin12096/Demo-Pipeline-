{{ config(
    materialized='table'
) }}

SELECT
    Matomo_Measurable_Name AS matomoMeasurableName,
    ID AS idSite,
    BU AS businessUnit,
    Publication__Brand AS publicationBrand,
    Speciality AS specialty,
    Notes AS notes
FROM {{ source('bronze', 'matomo_site_bu_pub_brand_spec_mapping') }}