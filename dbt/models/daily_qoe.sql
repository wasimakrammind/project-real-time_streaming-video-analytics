select cast(window_time as date) as day, region, cdn,
       sum(samples) as samples,
       sum(rebuffer_ms) / nullif(sum(play_ms), 0) as rebuffer_ratio,
       sum(errors)::double / nullif(sum(samples), 0) as error_rate,
       sum(startup_ms) / nullif(sum(samples), 0) as avg_startup_ms,
       sum(bitrate_kbps) / nullif(sum(samples), 0) as avg_bitrate_kbps
from {{ ref('stg_qoe_windows') }}
group by 1, 2, 3
