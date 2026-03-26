{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="currency_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only take the current version of each currency from the snapshot
        select t.* from {{ ref("snp_currency") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["currency_id"]) }} as currency_unique_id,

            -- DETAILS
            t.currency_id,
            t.currency_name,
            t.symbol,

            -- DATES / TIMESTAMPS
            t.updated_at,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["currency_id"]) }} as currency_surr_id

        from current_snapshot t

        {% if is_incremental() %}
            -- Only process changes since the max updated_at in target
            where
                t.updated_at > (
                    select
                        coalesce(max(updated_at), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
        {% endif %}
    )

-- dbt uses this SELECT as the "USING" subquery for MERGE
select *
from source_rows
