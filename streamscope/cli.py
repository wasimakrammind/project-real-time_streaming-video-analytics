import argparse
import csv
import json
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from .store import DISTRIBUTED_STALE_SECONDS, Store
from .telemetry import Generator


def export_gold(store, output):
    target = Path(output)
    target.parent.mkdir(parents=True, exist_ok=True)
    with store.connect() as db, target.open('w', newline='', encoding='utf-8') as f:
        rows = db.execute('SELECT * FROM gold ORDER BY window_start,stream,region,cdn')
        writer = csv.writer(f)
        writer.writerow([d[0] for d in rows.description])
        writer.writerows(rows)


def serve(args):
    store = Store(args.db, stale_after=DISTRIBUTED_STALE_SECONDS) if args.external else Store(args.db)
    state = dict(incident_until=0,signals=[],mode='Kafka / Spark / Delta' if args.external else 'Local Python / SQLite')
    lock = threading.Lock()
    stop = threading.Event()
    gen = Generator(random.SystemRandom().randrange(2**32))

    def worker():
        tick = 0
        while not stop.is_set():
            now = time.time()
            with lock:
                impaired = now < state['incident_until']
            if not args.external:
                store.ingest([gen.event(now, impaired) for _ in range(args.rate)], now)
            signals = store.evaluate(now)
            with lock:
                state['signals'] = signals
            if tick % 30 == 0:
                store.batch()
            if args.retention_minutes and tick % 60 == 0:
                store.prune(now, raw_minutes=args.retention_minutes)
            tick += 1
            stop.wait(1)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def send(self, body, content_type='application/json', status=200):
            if isinstance(body, dict):
                body = json.dumps(body).encode()
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urlparse(self.path).path
            if path == '/api/state':
                result = store.snapshot()
                with lock:
                    result.update(state)
                self.send(result)
            elif path == '/health':
                snap = store.snapshot()
                self.send(dict(status='stale' if snap['stale'] else 'ok',mode=state['mode']), status=503 if snap['stale'] else 200)
            elif path == '/metrics':
                snap = store.snapshot()
                lines = ['# TYPE streamscope_ingest_stale gauge',f"streamscope_ingest_stale {int(snap['stale'])}"]
                lines.extend(['# TYPE streamscope_playback_events_per_second gauge',
                              f"streamscope_playback_events_per_second {snap['throughput_eps']}"])
                if snap['event_age_seconds'] is not None:
                    lines.extend(['# TYPE streamscope_event_age_seconds gauge',f"streamscope_event_age_seconds {snap['event_age_seconds']}"])
                for key,value in snap['meta'].items():
                    if key.startswith('spark_'):
                        lines.append(f'streamscope_{key} {value}')
                for g in snap['groups']:
                    labels = json.dumps(g['region']),json.dumps(g['cdn'])
                    lines.append(f'streamscope_rebuffer_ratio{{region={labels[0]},cdn={labels[1]}}} {g["rebuffer_ratio"]}')
                lines.append(f"streamscope_alerts_firing {sum(a['status']=='firing' for a in snap['alerts'])}")
                self.send(('\n'.join(lines)+'\n').encode(),'text/plain; version=0.0.4')
            elif path in ('/', '/app.js', '/style.css'):
                name = 'index.html' if path == '/' else path[1:]
                mime = {'index.html':'text/html','app.js':'application/javascript','style.css':'text/css'}[name]
                self.send((Path(__file__).parent/'static'/name).read_bytes(),mime)
            else:
                self.send(dict(error='not found'),status=404)

        def do_POST(self):
            # Local-only control. Reject browser cross-origin writes.
            origin = self.headers.get('Origin')
            if origin and urlparse(origin).netloc != self.headers.get('Host'):
                self.send(dict(error='cross-origin writes disabled'),status=403)
                return
            if args.external:
                self.send(dict(error='External mode: producer controls incident schedule'),status=409)
            elif self.path in ('/api/incident','/api/recover'):
                with lock:
                    state['incident_until'] = time.time()+90 if self.path.endswith('incident') else 0
                self.send(dict(ok=True))
            else:
                self.send(dict(error='not found'),status=404)

    server = ThreadingHTTPServer((args.host,args.port),Handler)
    thread = threading.Thread(target=worker,daemon=True)
    thread.start()
    print(f'StreamScope running at http://{args.host}:{args.port} ({state["mode"]})',flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
        thread.join(timeout=10)


def main():
    parser = argparse.ArgumentParser(description='StreamScope telemetry demo')
    parser.add_argument('command',choices=['serve','batch','export','demo'],nargs='?',default='serve')
    parser.add_argument('--db',default=os.getenv('SERVING_DB','data/serving.db'))
    parser.add_argument('--host',default='127.0.0.1')
    # Hosting platforms (Render, Railway, Fly.io) assign the listening port through PORT.
    parser.add_argument('--port',type=int,default=int(os.getenv('PORT','8501')))
    parser.add_argument('--retention-minutes',type=int,default=int(os.getenv('RETENTION_MINUTES','0')),
                        help='Delete raw/clean events older than this (0 keeps everything); for always-on hosting')
    parser.add_argument('--rate',type=int,default=60)
    parser.add_argument('--external',action='store_true')
    parser.add_argument('--output',default='data/gold.csv')
    args = parser.parse_args()
    if args.command == 'serve':
        serve(args)
    elif args.command == 'batch':
        Store(args.db).batch()
    elif args.command == 'export':
        export_gold(Store(args.db),args.output)
    else:
        store = Store(args.db)
        gen = Generator()
        start = int(time.time())-240
        fired = False
        anomalies = 0
        for tick in range(240):
            now = start+tick
            store.ingest([gen.event(now,60 <= tick < 130) for _ in range(60)],now)
            signals = store.evaluate(now)
            anomalies += sum(s['anomaly'] for s in signals)
            fired |= any(a['status']=='firing' for a in store.snapshot(now)['alerts'])
        store.batch()
        report = dict(events=14400,alert_fired=fired,anomaly_signals=anomalies,final=store.snapshot(start+239))
        Path(args.output).parent.mkdir(parents=True,exist_ok=True)
        Path(args.output).write_text(json.dumps(report,indent=2),encoding='utf-8')
        print(json.dumps({k:v for k,v in report.items() if k!='final'}))


if __name__ == '__main__':
    main()
