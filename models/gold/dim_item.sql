{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="item_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only keep the current (latest) version of each item from the snapshot
        select t.* from {{ ref("snp_item") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY (deterministic)
            {{ dbt_utils.generate_surrogate_key(["item_id"]) }} as item_unique_id,

            -- DETAILS
            t.item_id,
            t.standard_cost as cost,
            t.created_date,
            t.description,
            t.name as display_name,
            -- Keeping both display_name and item_name for downstream use
            t.status as is_inactive,
            t.name as item_name,
            t.item_type,

            -- DATES / TIMESTAMPS
            t.last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["item_id"]) }}as item_surr_id

        -- If you want boolean for is_inactive, replace the `t.status AS is_inactive`
        -- above with:
        -- CASE 
        -- WHEN LOWER(t.status) IN ('inactive','false','0','n') THEN TRUE
        -- WHEN LOWER(t.status) IN ('active','true','1','y')   THEN FALSE
        -- ELSE NULL
        -- END AS is_inactive
        from current_snapshot t

        {% if is_incremental() %}
            -- Only process changes newer than what's already in the target
            where
                t.last_modified_date > (
                    select
                        coalesce(max(last_modified_date), '1900-01-01'::timestamp_ntz)
                    from {{ this }}
                )
        {% endif %}
    )

-- dbt uses this SELECT as the "USING" subquery for MERGE
select *
from source_rows
