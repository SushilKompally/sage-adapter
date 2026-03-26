{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="reporting_period_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only the current version of each reporting period from the snapshot
        select t.* from {{ ref("snp_reporting_period") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["record_no"]) }} as reporting_period_unique_id,

            -- DETAILS
            t.record_no as reporting_period_id,
            t.end_date,
            t.name as period_name,
            t.start_date,

            -- DATES / TIMESTAMPS
            t.last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["record_no"]) }} as reporting_period_surr_id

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
