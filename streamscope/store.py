"""Transactional local serving store. Ratios are weighted by playback duration."""
import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from .telemetry import validate

SCHEMA = """
CREATE TABLE IF NOT EXISTS bronze(id INTEGER PRIMARY KEY, received REAL, payload TEXT);
CREATE TABLE IF NOT EXISTS quarantine(id INTEGER PRIMARY KEY, received REAL, reason TEXT, payload TEXT);
CREATE TABLE IF NOT EXISTS silver(event_id TEXT PRIMARY KEY, event_time REAL, stream TEXT,
 region TEXT, cdn TEXT, startup_ms REAL, bitrate_kbps REAL, play_ms REAL, rebuffer_ms REAL,
 cdn_latency_ms REAL, error INTEGER);
CREATE INDEX IF NOT EXISTS silver_time ON silver(event_time);
CREATE TABLE IF NOT EXISTS gold(window_start REAL, stream TEXT, region TEXT, cdn TEXT,
 samples INTEGER, startup_ms REAL, bitrate_kbps REAL, play_ms REAL, rebuffer_ms REAL,
 cdn_latency_ms REAL, errors INTEGER, PRIMARY KEY(window_start,stream,region,cdn));
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, opened REAL, updated REAL,
 region TEXT, cdn TEXT, status TEXT, ratio REAL, message TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS active_alert ON alerts(region,cdn) WHERE status='firing';
CREATE TABLE IF NOT EXISTS baselines(region TEXT,cdn TEXT,n INTEGER,mean REAL,variance REAL,
 PRIMARY KEY(region,cdn));
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value REAL);
CREATE TABLE IF NOT EXISTS daily(day TEXT,region TEXT,cdn TEXT,samples INTEGER,
 rebuffer_ratio REAL,error_rate REAL,avg_startup_ms REAL,PRIMARY KEY(day,region,cdn));
"""


# Local mode ingests every second. Distributed gold batches publish every ~5-25 s, so the
# external dashboard uses DISTRIBUTED_STALE_SECONDS to tolerate slow batches without hiding stalls.
STALE_AFTER_SECONDS = 15
DISTRIBUTED_STALE_SECONDS = 45
MAX_ANCHOR_LAG = 300


class Store:
    def __init__(self, path, stale_after=STALE_AFTER_SECONDS):
        self.path = str(path)
        self.stale_after = stale_after
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript(SCHEMA)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        try:
            with db:
                yield db
        finally:
            db.close()

    def ingest(self, events, now=None):
        now = time.time() if now is None else now
        accepted = 0
        with self.connect() as db:
            old = db.execute("SELECT value FROM meta WHERE key='max_event_time'").fetchone()
            maximum = old[0] if old else 0
            cutoff = maximum - 120
            for event in events:
                payload = json.dumps(event)
                db.execute("INSERT INTO bronze(received,payload) VALUES (?,?)", (now, payload))
                try:
                    validate(event)
                    if event['event_time'] > now + 30:
                        raise ValueError("event time exceeds 30 second future tolerance")
                    if event['event_time'] < cutoff:
                        raise ValueError("event is beyond 120 second lateness allowance")
                except ValueError as exc:
                    db.execute("INSERT INTO quarantine(received,reason,payload) VALUES (?,?,?)", (now, str(exc), payload))
                    continue
                e = event
                values = tuple(e[k] for k in ("event_id", "event_time", "stream", "region", "cdn", "startup_ms", "bitrate_kbps", "play_ms", "rebuffer_ms", "cdn_latency_ms", "error"))
                inserted = db.execute("INSERT OR IGNORE INTO silver VALUES (?,?,?,?,?,?,?,?,?,?,?)", values).rowcount
                if inserted:
                    accepted += 1
                    maximum = max(maximum, e['event_time'])
                    bucket = int(e['event_time'] // 10) * 10
                    db.execute("""INSERT INTO gold VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(window_start,stream,region,cdn) DO UPDATE SET
                    samples=samples+1,startup_ms=startup_ms+excluded.startup_ms,
                    bitrate_kbps=bitrate_kbps+excluded.bitrate_kbps,play_ms=play_ms+excluded.play_ms,
                    rebuffer_ms=rebuffer_ms+excluded.rebuffer_ms,cdn_latency_ms=cdn_latency_ms+excluded.cdn_latency_ms,
                    errors=errors+excluded.errors""", (bucket,e['stream'],e['region'],e['cdn'],1,e['startup_ms'],e['bitrate_kbps'],e['play_ms'],e['rebuffer_ms'],e['cdn_latency_ms'],e['error']))
            db.execute("INSERT OR REPLACE INTO meta VALUES ('max_event_time',?)", (maximum,))
            db.execute("INSERT OR REPLACE INTO meta VALUES ('last_ingest',?)", (now,))
        return accepted

    def prune(self, now=None, raw_minutes=30, gold_hours=48):
        """Bound storage for long-running hosted demos.

        Raw, quarantined and clean events older than raw_minutes are deleted. That is safe for
        deduplication because ingest already rejects events more than 120 s behind the newest
        event time. Gold windows are kept for gold_hours so today's and yesterday's daily rollups
        stay complete; older daily rows are left untouched.
        """
        now = time.time() if now is None else now
        raw_cutoff = now - max(raw_minutes, 5) * 60
        with self.connect() as db:
            removed = sum(db.execute(sql, (raw_cutoff,)).rowcount for sql in (
                "DELETE FROM bronze WHERE received < ?",
                "DELETE FROM quarantine WHERE received < ?",
                "DELETE FROM silver WHERE event_time < ?"))
            removed += db.execute("DELETE FROM gold WHERE window_start < ?", (now - gold_hours * 3600,)).rowcount
        return removed

    def publish_gold(self, rows):
        """Spark emits full updated window aggregates; overwrite, never add on replay."""
        with self.connect() as db:
            published = False
            for r in rows:
                published = True
                db.execute("INSERT OR REPLACE INTO gold VALUES (?,?,?,?,?,?,?,?,?,?,?)", tuple(r[k] for k in ('window_start','stream','region','cdn','samples','startup_ms','bitrate_kbps','play_ms','rebuffer_ms','cdn_latency_ms','errors')))
                if 'max_event_time' in r:
                    db.execute("INSERT INTO meta VALUES ('max_event_time',?) ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)", (r['max_event_time'],))
            if published:
                db.execute("INSERT OR REPLACE INTO meta VALUES ('last_ingest',?)", (time.time(),))

    @staticmethod
    def _anchor(db, now):
        """End of the rolling KPI window: the newest processed event time, not the wall clock.

        Distributed processing publishes results tens of seconds after the events occur;
        a wall-clock window would then cover partly empty windows and understate traffic.
        The anchor never moves beyond MAX_ANCHOR_LAG seconds behind now, so a stalled
        pipeline still drains to an empty window (and the stale flag reports the stall).
        """
        row = db.execute("SELECT value FROM meta WHERE key='max_event_time'").fetchone()
        latest = row[0] if row else now
        return max(now-MAX_ANCHOR_LAG, min(now, latest))

    def evaluate(self, now=None):
        now = time.time() if now is None else now
        with self.connect() as db:
            anchor = self._anchor(db, now)
            rows = db.execute("""SELECT region,cdn,sum(samples) samples,
            sum(rebuffer_ms)/sum(play_ms) ratio FROM gold WHERE window_start>=?
            GROUP BY region,cdn""", (anchor-60,)).fetchall()
            signals = []
            for row in rows:
                region,cdn,n,ratio = tuple(row)
                if n < 30:
                    continue
                base = db.execute("SELECT n,mean,variance FROM baselines WHERE region=? AND cdn=?", (region,cdn)).fetchone()
                z = (ratio-base['mean']) / max(base['variance'] ** .5, .002) if base and base['n'] >= 10 else 0
                signals.append(dict(region=region,cdn=cdn,z_score=round(z,2),anomaly=z>3,ready=bool(base and base['n']>=10)))
                active = db.execute("SELECT id FROM alerts WHERE region=? AND cdn=? AND status='firing'", (region,cdn)).fetchone()
                if ratio > .03:
                    message = f"Rebuffer ratio {ratio:.1%} exceeds 3%; inspect {cdn} / {region}"
                    if active:
                        db.execute("UPDATE alerts SET updated=?,ratio=?,message=? WHERE id=?", (now,ratio,message,active[0]))
                    else:
                        db.execute("INSERT INTO alerts(opened,updated,region,cdn,status,ratio,message) VALUES (?,?,?,?,'firing',?,?)", (now,now,region,cdn,ratio,message))
                elif active and ratio < .015:
                    db.execute("UPDATE alerts SET status='resolved',updated=?,ratio=? WHERE id=?", (now,ratio,active[0]))
                if ratio < .015:
                    count,mean,var = tuple(base) if base else (0,ratio,.000004)
                    delta = ratio-mean
                    db.execute("INSERT OR REPLACE INTO baselines VALUES (?,?,?,?,?)", (region,cdn,count+1,mean+.1*delta,.9*(var+.1*delta*delta)))
            db.execute("INSERT OR REPLACE INTO meta VALUES ('last_evaluation',?)", (now,))
        return signals

    def batch(self):
        with self.connect() as db:
            db.execute("""INSERT OR REPLACE INTO daily SELECT date(window_start,'unixepoch'),region,cdn,
            sum(samples),sum(rebuffer_ms)/sum(play_ms),1.0*sum(errors)/sum(samples),
            sum(startup_ms)/sum(samples) FROM gold GROUP BY 1,2,3""")
            db.execute("INSERT OR REPLACE INTO meta VALUES ('last_batch',?)", (time.time(),))

    def snapshot(self, now=None):
        now = time.time() if now is None else now
        with self.connect() as db:
            anchor = self._anchor(db, now)
            groups = [dict(r) for r in db.execute("""SELECT region,cdn,sum(samples) samples,
            sum(play_ms) play_ms,sum(rebuffer_ms) rebuffer_ms,
            sum(rebuffer_ms)/sum(play_ms) rebuffer_ratio, sum(startup_ms)/sum(samples) startup_ms,
            sum(bitrate_kbps)/sum(samples) bitrate_kbps,1.0*sum(errors)/sum(samples) error_rate
            FROM gold WHERE window_start>=? GROUP BY region,cdn ORDER BY region,cdn""", (anchor-60,))]
            history = [dict(r) for r in db.execute("""SELECT window_start,region,cdn,sum(rebuffer_ms)/sum(play_ms) ratio
            FROM gold WHERE window_start>=? GROUP BY 1,2,3 ORDER BY 1""", (now-600,))]
            alerts = [dict(r) for r in db.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT 30")]
            counts = {t:db.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ('bronze','silver','quarantine','gold')}
            meta = dict(db.execute("SELECT key,value FROM meta"))
            daily = [dict(r) for r in db.execute("SELECT * FROM daily ORDER BY day DESC LIMIT 30")]
        return dict(now=now,groups=groups,history=history,alerts=alerts,counts=counts,meta=meta,daily=daily,
                    throughput_eps=sum(g['samples'] for g in groups)/60,
                    event_age_seconds=max(0,now-meta['max_event_time']) if meta.get('max_event_time') else None,
                    stale=now-meta.get('last_ingest',0)>self.stale_after)

    def record_progress(self, values):
        with self.connect() as db:
            db.executemany('INSERT OR REPLACE INTO meta VALUES (?,?)',values.items())
