"""Run after compose up; save evidence only after real Kafka/Delta/alert checks pass."""
import argparse
import json
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path


def docker(*args):
    return subprocess.check_output(['docker','compose',*args],text=True,timeout=60)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url',default='http://127.0.0.1:8501')
    parser.add_argument('--timeout',type=int,default=600)
    parser.add_argument('--output',default='docs/distributed-evidence.json')
    args = parser.parse_args()
    start = time.time()
    firing = None
    while time.time()-start < args.timeout:
        try:
            with urllib.request.urlopen(args.url+'/api/state',timeout=10) as response:
                state = json.load(response)
            assert state['mode']=='Kafka / Spark / Delta','Wrong dashboard mode: stop the local Python server'
            if state['counts']['gold'] > 0:
                for alert in state['alerts']:
                    if alert['region']=='us-east' and alert['cdn']=='cdn-b' and alert['opened']>=start-300:
                        if alert['status']=='firing' and firing is None:
                            firing = state
                        if firing and alert['status']=='resolved' and any(a['id']==alert['id'] for a in firing['alerts']):
                            code = "import json,pathlib; p=pathlib.Path('/data/lakehouse'); print(json.dumps({n:len(list((p/n/'_delta_log').glob('*.json'))) for n in ['bronze','silver','gold']}))"
                            commits = json.loads(docker('exec','-T','dashboard','python','-c',code))
                            assert all(v>1 for v in commits.values()),'Expected data commits after Delta table initialization'
                            topic = docker('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','localhost:9092','--describe','--topic','playback')
                            metrics = urllib.request.urlopen(args.url+'/metrics',timeout=10).read().decode()
                            assert 'streamscope_spark_bronze_input_rows_per_second' in metrics,'No Spark ingestion progress'
                            report = dict(verified_at=time.time(),delta_commit_counts=commits,kafka_topic=topic,
                                          firing_snapshot=firing,recovery_snapshot=state,metrics=metrics)
                            target = Path(args.output); target.parent.mkdir(parents=True,exist_ok=True)
                            target.write_text(json.dumps(report,indent=2),encoding='utf-8')
                            print(f'PASS: real Kafka / Spark / Delta, alert and recovery. Evidence: {target}')
                            return
            print(f"Waiting: gold={state['counts']['gold']}, observed_firing={firing is not None}, stale={state['stale']}",flush=True)
        except (urllib.error.URLError,TimeoutError,ConnectionError) as exc:
            print(f'Waiting for dashboard: {exc}',flush=True)
        time.sleep(5)
    raise SystemExit('FAIL: distributed acceptance deadline exceeded; inspect docker compose logs')


if __name__ == '__main__':
    main()
