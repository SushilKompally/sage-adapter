{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="TRANSACTIONS_UNIQUE_ID",
        on_schema_change="append_new_columns",
    )
}}

with
    -- Current rows from snapshots (dbt snapshots → only latest version)
    ge as (select * from {{ ref("snp_entry") }} where dbt_valid_to is null),
    gb as (select * from {{ ref("snp_batch") }} where dbt_valid_to is null),
    gd as (select * from {{ ref("snp_detail") }} where dbt_valid_to is null),
    -- dim chart_of_account to replace the following dim_account
    ga as (select * from {{ ref("snp_account") }} where dbt_valid_to is null),
    rp as (select * from {{ ref("snp_reporting_period") }} where dbt_valid_to is null),

    -- Build the rowset to merge
    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["gd.record_no", "ge.record_no"]) }}
            as transactions_unique_id,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["transactions_unique_id"]) }}
            as transaction_surr_id,

            -- FOREIGN KEYS
            gd.batch_key as transaction_id,
            gb.record_no as tran_id,
            ge.record_no as transaction_line_id,
            ge.account_key as account_id,
            ge.itemid,
            ge.classid,
            -- concat(ge.account_key, ge.class_id) CHART_OF_ACCOUNTS_UNIQUE_ID, --need
            -- to add more keys
            gb.batch_date as reporting_period_id,
            ge.currency as currency_id,
            gd.location_id as subsidiary_id,
            gd.quantity,
            gd.total_due,
            gd.trx_amount,
            customer_id,
            vendor_id,
            ge.locationkey as location_id,
            ge.departmentkey as department_id,
            gb.batch_date as posting_period_date,
            ge.line_no as transaction_line_number,
            gd.line_no as account_line_number,
            gb.batch_title as title,
            gb.batch_title as memo,
            ge.state,

            -- ge.employee_id,
            -- gd.entity_id,
            -- ge.billing_address_id,
            -- ge.shipping_address_id,
            -- ge.transaction_status_id,
            /* Not available per your note; keep placeholder NULL and type */
            -- NULL::NUMBER AS accounting_book_id,
            -- DETAILS
            ga.account_no as account_number,
            ga.account_type,
            ga.title as account_name,
            ge.tr_type as transaction_type,
            gb.batch_no as transaction_number,

            gd.entry_state as transaction_accounting_posting_flag,

            -- MEASURES
            ge.trx_amount as net_amount,
            gd.amount,
            -- amount is also present in ge and we need to find base and converted
            -- amount across amount, net amount and trx_amount
            -- converted_amount 
            -- DERIVED / HELPER KEYS
            {{ dbt_utils.generate_surrogate_key(["gd.account_no", "gd.class_id"]) }}
            as chart_of_accounts_unique_id,
            {{
                dbt_utils.generate_surrogate_key(
                    ["gd.location_id", "ge.account_key", "ge.currency"]
                )
            }} as consolidated_exchange_rate_unique_id,

            -- DATES / TIMESTAMPS
            ge.entry_date as tran_date,
            rp.start_date,
            rp.end_date,
            gd.when_due as due_date,
            gd.when_paid as close_date,

            -- LOOKUPS
            /* Not available per your note; keep placeholder NULL and type */
            gd.state as transaction_status_name,

            -- AUDIT / METADATA
            gd.record_type,
            cast(
                coalesce(
                    ge.whenmodified, gd.last_modified_date, gb.last_modified_date
                ) as timestamp_ntz
            ) as last_modified_date

        from ge
        left join gb on cast(ge.line_no as varchar) = cast(gb.record_no as varchar)
        left join gd on cast(ge.record_no as varchar) = cast(gd.record_no as varchar)
        left join ga on cast(ga.record_no as varchar) = cast(ge.line_no as varchar)
        left join rp on cast(gb.batch_date as varchar) = cast(rp.start_date as varchar)

        {% if is_incremental() %}
            -- Robust incremental filter with small lookback and >= to avoid missing
            -- ties/late arrivals
            where
                coalesce(ge.whenmodified, gd.last_modified_date, gb.last_modified_date)
                is not null
                and cast(
                    coalesce(
                        ge.whenmodified, gd.last_modified_date, gb.last_modified_date
                    ) as timestamp_ntz
                ) >= (
                    select
                        coalesce(
                            dateadd(
                                minute,
                                -10,
                                max(cast(last_modified_date as timestamp_ntz))
                            ),
                            '1900-01-01'::timestamp_ntz
                        )
                    from {{ this }}
                )
        {% endif %}
    )

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows
