{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="account_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Use only the current version of each record from the snapshot
        select t.* from {{ ref("snp_account") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["account_no"]) }} as account_unique_id,

            -- ACCOUNT IDENTIFIERS
            t.account_no as account_number,
            t.account_no as account_id,
            t.title as account_name,
            t.title as account_title,

            -- ACCOUNT CLASSIFICATION
            t.account_type,
            t.category,
            t.category_key,
            t.normal_balance,
            
            -- ACCOUNT HIERARCHY
            t.alternative_account,
            t.close_to_acct_key,
            t.closing_account_no,
            t.closing_account_title,
            t.closing_type,

            -- ACCOUNT ATTRIBUTES
            t.status,
            t.taxable,
            t.subledger_control_on,
            t.enable_gl_matching,
            
            -- REQUIREMENT FLAGS
            t.require_class,
            t.require_customer,
            t.require_dept,
            t.require_employee,
            t.require_item,
            t.require_loc,
            t.require_project,
            t.require_vendor,
            t.require_warehouse,

            -- AUDIT FIELDS
            t.record_no,
            t.record_url,
            t.created_by,
            t.created_by_login_id,
            t.modified_by,
            t.modified_by_login_id,

            -- DATES / TIMESTAMPS
            t.created_date,
            t.last_modified_date,

            -- SURROGATE KEY
            {{ dbt_utils.generate_surrogate_key(["account_no"]) }} as account_surr_id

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