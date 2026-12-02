-- Staging model: one row per row of an ACCEPTED customer-change file.
-- Values are validated here (dbt), the way Python staging validates sales:
-- invalid rows stay, with reject_reasons, so they can be inspected.
with manifest as (
    select
        ingestion_id,
        sha256,
        stored_path,
        -- order of arrival: a later file corrects an earlier one
        row_number() over (order by ingested_at_utc, ingestion_id) as file_rank
    from {{ source('raw', 'manifest') }}
    where source_name = 'customer_changes_synthetic'
      and status = 'accepted'
      -- a retracted file is out (ADR 0018); its bytes stay in raw
      and ingestion_id not in (
          select retracts from {{ source('raw', 'manifest') }}
          where status = 'retraction' and retracts is not null
      )
),

raw_rows as (
    select r.*, m.ingestion_id, m.sha256, m.file_rank
    from {{ source('raw', 'customer_changes') }} as r
    join manifest as m on ends_with(r.filename, '/' || m.stored_path)
),

typed as (
    select
        ingestion_id,
        sha256 as source_file_sha256,
        file_rank,
        trim(CustomerID) as customer_id,
        EffectiveAtUTC as raw_effective_at,
        -- an explicit 'Z' is required: a naive time can't be placed on the timeline
        case
            when regexp_full_match(trim(EffectiveAtUTC), '\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z')
            then try_cast(trim(EffectiveAtUTC) as timestamptz)
        end as effective_at_utc,
        nullif(trim(Country), '') as country,
        lower(trim(Segment)) as segment
    from raw_rows
)

select
    *,
    list_filter([
        case when not regexp_full_match(coalesce(customer_id, ''), '\d{5}') then 'invalid_customer_id' end,
        case when effective_at_utc is null then 'invalid_effective_at' end,
        case when country is null then 'missing_country' end,
        case when segment is null or segment not in ('retail', 'wholesale') then 'invalid_segment' end
    ], reason -> reason is not null) as reject_reasons
from typed
