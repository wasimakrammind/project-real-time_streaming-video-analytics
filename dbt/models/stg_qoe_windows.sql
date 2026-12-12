select *, to_timestamp(window_start) as window_time
from read_csv_auto('{{ env_var("QOE_GOLD_CSV", "../data/gold.csv") }}', header=true)
