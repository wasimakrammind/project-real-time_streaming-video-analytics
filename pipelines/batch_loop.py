"""Automated local gold snapshot + dbt run; exits nonzero on failed batch."""
import argparse
import os
import shutil
import subprocess
import time
from pathlib import Path
from streamscope.cli import export_gold
from streamscope.store import Store


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--interval',type=int,default=300)
    p.add_argument('--once',action='store_true')
    p.add_argument('--db',default='data/serving.db')
    args = p.parse_args()
    if args.interval < 1:
        p.error('interval must be positive')
    executable = shutil.which('dbt')
    if not executable:
        p.error('dbt missing: activate your environment and pip install -e ".[batch]"')
    root = Path(__file__).resolve().parents[1]
    store = Store(args.db)
    while True:
        export_gold(store,root/'data/gold.csv')
        env = dict(os.environ,QOE_GOLD_CSV=str(root/'data/gold.csv'),QOE_DUCKDB_PATH=str(root/'data/analytics.duckdb'))
        subprocess.run([executable,'build','--profiles-dir','.'],cwd=root/'dbt',env=env,check=True)
        if args.once:
            return
        time.sleep(args.interval)


if __name__ == '__main__':
    main()
