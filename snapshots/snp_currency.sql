{% snapshot snp_currency %}
    {{
        config(
            unique_key="currency_id",
            strategy="check",
            check_cols=["currency_name", "symbol", "updated_at"],
        )
    }}

    select
        {{ clean_string("currency_id") }} as currency_id,
        {{ clean_string("currency_name") }} as currency_name,
        {{ clean_string("symbol") }} as symbol,
        {{ safe_timestamp_ntz("created_at") }} as created_at,
        {{ safe_timestamp_ntz("updated_at") }} as updated_at,
        {{ safe_timestamp_ntz("current_timestamp()") }} as silver_load_date
    from {{ ref("currency") }}
{% endsnapshot %}
