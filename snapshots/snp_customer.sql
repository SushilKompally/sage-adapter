{% snapshot snp_customer %}
    {{
        config(
            unique_key="customer_id",
            strategy="check",
            check_cols=[
                "account_key",
                "ar_account_title",
                "ar_account",
                "cust_type",
                "status"

            ]
        )
    }}

    select
        account_key,
        ar_account,
        ar_account_title,
        ar_invoice_print_template_id,
        created_by,
        created_by_login_id,
        customer_id,
        cust_type,
        cust_type_key,
        delivery_options,
        display_contact_cellphone,
        display_contact_company_name,
        display_contact_contact_name,
        display_contact_email_1,
        display_contact_email_2,
        display_contact_first_name,
        display_contact_last_name,
        display_contact_mail_address_city,
        status,
        total_due,
        created_date,
        last_modified_date,
        silver_load_date
    from {{ ref("customer") }}
{% endsnapshot %}
