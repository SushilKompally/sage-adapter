{% snapshot snp_department %}
    {{
        config(
            unique_key="department_id",
            strategy="check",
            check_cols=[
                "parent_id",
                "status",
                "department_name",
                "cust_title",
                "last_modified_date"

            ]
        )
    }}

    select
        created_by,
        cust_title,
        department_id,
        modified_by,
        parent_id,
        parent_key,
        parent_name,
        record_url,
        record_no,
        status,
        supervisor_id,
        supervisor_key,
        supervisor_name,
        department_name,
        created_date,
        last_modified_date,
        silver_load_date
    from {{ ref("department") }}
{% endsnapshot %}
