{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="customer_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Use only the current version of each record from the snapshot
        select t.* from {{ ref("snp_customer") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["customer_id"]) }} as customer_unique_id,

            -- CUSTOMER IDENTIFIERS
            t.customer_id,
            t.display_contact_company_name as customer_name,
            
            -- CUSTOMER CLASSIFICATION
            t.cust_type as customer_type,
            t.cust_type_key,
            
            -- CUSTOMER ACCOUNT INFO
            t.account_key,
            t.ar_account,
            t.ar_account_title,
            t.ar_invoice_print_template_id,
            
            -- CONTACT INFORMATION
            t.display_contact_contact_name as contact_name,
            t.display_contact_first_name as contact_first_name,
            t.display_contact_last_name as contact_last_name,
            t.display_contact_email_1 as email_1,
            t.display_contact_email_2 as email_2,
            t.display_contact_cellphone as phone,
            
            -- ADDRESS INFORMATION
            t.display_contact_mail_address_city as city,
            
            -- CUSTOMER ATTRIBUTES
            t.status,
            t.delivery_options,
            t.total_due,
            
            -- AUDIT FIELDS
            t.created_by,
            t.created_by_login_id,

            -- DATES / TIMESTAMPS
            t.created_date,
            t.last_modified_date,

            -- SURROGATE KEY
            {{ dbt_utils.generate_surrogate_key(["customer_id"]) }} as customer_surr_id

        from current_snapshot t

        {% if is_incremental() %}
            -- Only process changes newer than what's already loaded
            where
                t.last_modified_date > (
                    select
                        coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
        {% endif %}
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows