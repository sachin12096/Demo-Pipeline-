{{ config(
    materialized='table',
) }}

select
    cast(AccountName as varchar(255))       as accountName,
    cast(GA4AccountID as varchar(255))      as ga4AccountId,
    cast(GA4PropertyID as varchar(255))     as ga4PropertyId,
    cast(GA4PropertyName as varchar(255))   as ga4PropertyName,
    cast(BU as varchar(255))                as businessUnit,
    cast(PublicationBrand as varchar(255))  as publicationBrand,
    cast(Specialty as varchar(255))         as specialty,
    cast(GA4MeasurementID as varchar(255))  as ga4MeasurementId,
    cast(Notes as varchar(255))             as notes,
    cast(URL as varchar(255))               as url
from {{ source('bronze', 'ga4_bu_pub_brand_spec_mapping') }}
