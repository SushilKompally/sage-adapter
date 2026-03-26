{% snapshot snp_account %}
    {{
        config(
            unique_key="account_no",
            strategy="check",
            check_cols=[
                "record_no",
                "title",
                "category_key",
                "account_type"
            ]
        )
    }}

    select
        account_no,
        account_type,
        alternative_account,
        category,
        category_key,
        close_to_acct_key,
        closing_account_no,
        closing_account_title,
        closing_type,
        created_by,
        created_by_login_id,
        enable_gl_matching,
        modified_by,
        modified_by_login_id,
        normal_balance,
        record_url,
        record_no,
        require_class,
        require_customer,
        require_dept,
        require_employee,
        require_item,
        require_loc,
        require_project,
        require_vendor,
        require_warehouse,
        status,
        subledger_control_on,
        taxable,
        title,
        created_date,
        last_modified_date,
        silver_load_date

    from {{ ref("account") }}

{% endsnapshot %}
