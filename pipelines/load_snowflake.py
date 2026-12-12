"""Upsert an exported gold CSV. Uses existing warehouse/database/schema, never provisions compute."""
import argparse
import csv
import os
import snowflake.connector


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input',default='data/gold.csv')
    args = parser.parse_args()
    config = {k:os.environ['SNOWFLAKE_'+k.upper()] for k in ('account','user','password','warehouse','database','schema')}
    with snowflake.connector.connect(**config) as conn:
        with conn.cursor() as cur:
            definition = '(window_start DOUBLE,stream VARCHAR,region VARCHAR,cdn VARCHAR,samples NUMBER,startup_ms DOUBLE,bitrate_kbps DOUBLE,play_ms DOUBLE,rebuffer_ms DOUBLE,cdn_latency_ms DOUBLE,errors NUMBER)'
            cur.execute('CREATE TABLE IF NOT EXISTS QOE_GOLD '+definition)
            cur.execute('CREATE TEMP TABLE QOE_STAGE '+definition)
            with open(args.input,newline='',encoding='utf-8') as f:
                reader = csv.DictReader(f)
                rows = [tuple(r[k] for k in ('window_start','stream','region','cdn','samples','startup_ms','bitrate_kbps','play_ms','rebuffer_ms','cdn_latency_ms','errors')) for r in reader]
            if rows:
                cur.executemany('INSERT INTO QOE_STAGE VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',rows)
                cur.execute('''MERGE INTO QOE_GOLD t USING QOE_STAGE s ON t.window_start=s.window_start
                 AND t.stream=s.stream AND t.region=s.region AND t.cdn=s.cdn
                 WHEN MATCHED THEN UPDATE SET samples=s.samples,startup_ms=s.startup_ms,
                 bitrate_kbps=s.bitrate_kbps,play_ms=s.play_ms,rebuffer_ms=s.rebuffer_ms,
                 cdn_latency_ms=s.cdn_latency_ms,errors=s.errors
                 WHEN NOT MATCHED THEN INSERT VALUES(s.window_start,s.stream,s.region,s.cdn,s.samples,
                 s.startup_ms,s.bitrate_kbps,s.play_ms,s.rebuffer_ms,s.cdn_latency_ms,s.errors)''')
            print(f'Loaded {len(rows)} window rows')


if __name__ == '__main__':
    main()
