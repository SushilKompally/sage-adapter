{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="subsidiary_unique_id",
        on_schema_change="append_new_columns",
    )
}}

with
    current_snapshot as (
        -- Only the current version of each record from the snapshot
        select t.* from {{ ref("snp_location_entity") }} t where t.dbt_valid_to is null
    ),

    source_rows as (
        select
            -- PRIMARY KEY (use business key, not snapshot meta)
            {{ dbt_utils.generate_surrogate_key(["t.location_id"]) }}
            as subsidiary_unique_id,

            -- DETAILS
            t.location_id as subsidiary_id,
            t.created_date,
            t.federal_id as subsidiary_number,
            t.entity as subsidiary_title,
            t.status as is_inactive,

            -- DATES / TIMESTAMPS
            cast(t.last_modified_date as timestamp_ntz) as last_modified_date,

            -- surrogate key
            {{ dbt_utils.generate_surrogate_key(["t.location_id"]) }}
            as subsidiary_surr_id

        -- Optional: include snapshot metadata if useful for auditing
        -- , t.dbt_valid_from
        -- , t.dbt_valid_to
        from current_snapshot t

        {% if is_incremental() %}
            -- Incremental guard with small lookback to avoid missing equal timestamps
            -- / late arrivals
            where
                t.last_modified_date is not null
                and cast(t.last_modified_date as timestamp_ntz) >= (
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
