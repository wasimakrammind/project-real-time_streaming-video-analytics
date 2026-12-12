select window_start, stream, region, cdn, count(*)
from {{ ref('stg_qoe_windows') }} group by 1,2,3,4 having count(*) > 1
