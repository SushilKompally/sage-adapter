{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="location_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only the current versions of locations from the snapshot
        select t.* from {{ ref("snp_location") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY
            {{ dbt_utils.generate_surrogate_key(["location_id"]) }} as location_unique_id,

            -- DETAILS
            t.location_id,
            t.name as location_full_name,
            t.country,
            t.location_type,
            t.parent_name as parent,
            t.entity as subsidiary_id,  -- adjust to entity_id if applicable
            t.status as is_inactive,

            -- DATES / TIMESTAMPS
            t.last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["location_id"]) }} as location_surr_id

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

-- dbt uses this SELECT as the USING subquery for MERGE
select *
from source_rows
