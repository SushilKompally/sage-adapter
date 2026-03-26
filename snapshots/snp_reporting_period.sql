{% snapshot snp_reporting_period %}
    {{
        config(
            unique_key="record_no", 
            strategy="check",
            check_cols=[
                "start_date",
                "end_date",
                "name",
                "last_modified_date",

            ]
        )
    }}

    select
        budgeting,
        date_type,
        end_date,
        header_1,
        header_2,
        name,
        record_url,
        record_no,
        start_date,
        status,
        created_date,
        last_modified_date,
        silver_load_date
    from {{ ref("reporting_period") }}
{% endsnapshot %}
