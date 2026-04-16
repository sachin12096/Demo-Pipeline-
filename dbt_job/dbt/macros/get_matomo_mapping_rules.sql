{% macro get_matomo_mapping_rules() %}
{%- set mapping_rules = [
    {"pattern": "%/cardiology%", "publication": "Cardiology", "business_unit": "Conexiant", "specialty": "Cardiology"},
    {"pattern": "%/dermatology%", "publication": "Dermatology", "business_unit": "Conexiant", "specialty": "Dermatology"},
    {"pattern": "%/endocrinology%", "publication": "Endocrinology", "business_unit": "Conexiant", "specialty": "Endocrinology"},
    {"pattern": "%/family-medicine%", "publication": "Family Medicine", "business_unit": "Conexiant", "specialty": "Family Medicine"},
    {"pattern": "%/infectious-disease%", "publication": "Infectious Disease", "business_unit": "Conexiant", "specialty": "Infectious Disease"},
    {"pattern": "%/gastroenterology%", "publication": "Gastroenterology", "business_unit": "Conexiant", "specialty": "Gastroenterology"},
    {"pattern": "%/internal-medicine%", "publication": "Internal Medicine", "business_unit": "Conexiant", "specialty": "Internal Medicine"},
    {"pattern": "%/neurology%", "publication": "Neurology", "business_unit": "Conexiant", "specialty": "Neurology"},
    {"pattern": "%/obgyn%", "publication": "OBGYN", "business_unit": "Conexiant", "specialty": "OBGYN"},
    {"pattern": "%/otolaryngology%", "publication": "Otolaryngology", "business_unit": "Conexiant", "specialty": "Otolaryngology"},
    {"pattern": "%/pediatrics%", "publication": " Pediatrics", "business_unit": "Conexiant", "specialty": "Pediatrics"},
    {"pattern": "%/psychiatry%", "publication": "Psychiatry", "business_unit": "Conexiant", "specialty": "Psychiatry"},
    {"pattern": "%/pulmonary%", "publication": "Pulmonary", "business_unit": "Conexiant", "specialty": "Pulmonary"},
    {"pattern": "%/rheumatology%", "publication": "Rheumatology", "business_unit": "Conexiant", "specialty": "Rheumatology"},
    {"pattern": "%/orthopedic-medicine%", "publication": "Orthopedic Medicine", "business_unit": "Conexiant", "specialty": "Orthopedic Medicine"},
    {"pattern": "%/radiology%", "publication": "Radiology", "business_unit": "Conexiant", "specialty": "Radiology"},
    {"pattern": "%/surgery%", "publication": "Surgery", "business_unit": "Conexiant", "specialty": "Surgery"},
    {"pattern": "%/pathology%", "publication": " Conexiant Pathology", "business_unit": "Conexiant Europe", "specialty": "Pathology"},
    {"pattern": "%/oncology%", "publication": "Oncology", "business_unit": "Conexiant", "specialty": "Oncology"},
    {"pattern": "%/dental%", "publication": "Conexiant Dental", "business_unit": "Dental - AEG", "specialty": "Dental"},
    {"pattern": "%/ophthalmology%", "publication": "Conexiant Ophthalmology", "business_unit": "Vision", "specialty": "Ophthalmology"},
    {"pattern": "%/optometry/publications/the-new-optometrist%", "publication": "The New Optometrist", "business_unit": "Vision", "specialty": "Optometry"},
    {"pattern": "%/optometry%", "publication": "Conexiant Optometry", "business_unit": "Vision", "specialty": "Optometry"},
    {"pattern": "%conexiant.com%", "publication": "Conexiant Other", "business_unit": "Conexiant", "specialty": "Other"}
] -%}
{{ return(mapping_rules) }}
{% endmacro %}
