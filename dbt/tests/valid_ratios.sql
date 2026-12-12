select * from {{ ref('daily_qoe') }}
where rebuffer_ratio < 0 or rebuffer_ratio > 1 or rebuffer_ratio is null
   or error_rate < 0 or error_rate > 1 or samples <= 0
