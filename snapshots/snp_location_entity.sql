{% snapshot snp_location_entity %}
    {{
        config(
            unique_key="record_no", 
            strategy="check",
            check_cols=[
                "created_date",
                "location_id",
                "federal_id",
                "entity",
                "status",
                "last_modified_date",

            ]
        )
    }}

    select
        accounting_type,
        address_country_default,
        business_days,
        created_by,
        cust_title,
        default_partial_exempt,
        enable_legal_contact,
        enable_legal_contact_tpar,
        entity,
        federal_id,
        first_month,
        first_month_tax,
        has_ie_relation,
        is_limited_entity,
        is_root,
        legal_country_code,
        location_id,
        modified_by,
        name,
        op_country,
        partial_exempt,
        record_url,
        record_no,
        report_print_as,
        start_open,
        status,
        statutory_reporting_period,
        tax_id,
        weekends,
        created_date,
        last_modified_date,
        silver_load_date
    from {{ ref("location_entity") }}
{% endsnapshot %}
