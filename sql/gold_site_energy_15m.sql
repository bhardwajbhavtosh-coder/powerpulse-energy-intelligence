-- Illustrative dbt-style model over the normalized silver energy event table.
-- Production implementation should parameterize the warehouse dialect and
-- use event-time watermark/correction semantics from streaming_design.md.
{{ config(materialized='incremental', unique_key=['window_start_utc', 'site_id', 'region']) }}

with power_events as (
    select
        event_time,
        site_id,
        region,
        value as power_kw,
        quality,
        event_id
    from {{ ref('silver_energy_events') }}
    where metric = 'active_power'
      and unit = 'kW'
      and quality in ('measured', 'corrected')
    {% if is_incremental() %}
      and event_time >= (select coalesce(max(window_start_utc), timestamp '1970-01-01')
                         from {{ this }}) - interval '30 minutes'
    {% endif %}
), windows as (
    select
        date_trunc('hour', event_time)
          + floor(extract(minute from event_time) / 15) * interval '15 minutes' as window_start_utc,
        site_id,
        region,
        power_kw,
        quality,
        event_id
    from power_events
)
select
    window_start_utc,
    site_id,
    region,
    avg(power_kw) as avg_demand_kw,
    max(power_kw) as peak_demand_kw,
    count(*) as sample_count,
    count(distinct event_id) as distinct_event_count,
    sum(case when quality = 'corrected' then 1 else 0 end) as corrected_sample_count,
    current_timestamp as model_updated_at
from windows
group by window_start_utc, site_id, region
