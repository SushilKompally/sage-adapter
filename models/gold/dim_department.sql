{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="department_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Use only the current version of each record from the snapshot
        select t.* from {{ ref("snp_department") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["department_id"]) }} as department_unique_id,

            -- DETAILS
            t.department_id as department_id,
            t.department_name as department_name,
            -- Option A: keep as-is text
            t.status as is_inactive,
            -- Option B: boolean mapping (uncomment if desired)
            -- CASE 
            -- WHEN LOWER(t.status) IN ('inactive','false','0','n') THEN TRUE
            -- WHEN LOWER(t.status) IN ('active','true','1','y') THEN FALSE
            -- ELSE NULL
            -- END                                           AS is_inactive,
            t.parent_id as parent,

            -- DATES / TIMESTAMPS
            t.last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["department_id"]) }} as department_surr_id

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
