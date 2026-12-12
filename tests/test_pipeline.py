import tempfile
import unittest
from pathlib import Path
from streamscope.store import Store
from streamscope.telemetry import Generator, validate


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name)/'test.db')
        self.gen = Generator()

    def event(self, now=1000, **kw):
        e = self.gen.event(now)
        e.update(region='us-east',cdn='cdn-b',stream='live-sports')
        e.update(kw)
        return e

    def test_replay_does_not_double_count(self):
        e = self.event()
        self.assertEqual(self.store.ingest([e,e],1000),1)
        self.assertEqual(self.store.ingest([e],1000),0)
        snap = self.store.snapshot(1000)
        self.assertEqual(snap['counts']['bronze'],3)
        self.assertEqual(snap['counts']['silver'],1)
        self.assertEqual(snap['groups'][0]['samples'],1)

    def test_weighted_ratio(self):
        self.store.ingest([self.event(play_ms=1000,rebuffer_ms=100),self.event(play_ms=9000,rebuffer_ms=0)],1000)
        self.assertAlmostEqual(self.store.snapshot(1000)['groups'][0]['rebuffer_ratio'],.01)

    def test_invalid_future_and_late_events_are_quarantined(self):
        self.store.ingest([self.event()],1000)
        self.store.ingest([self.event(879),self.event(1031),self.event(play_ms=-1)],1000)
        self.assertEqual(self.store.snapshot(1000)['counts']['quarantine'],3)
        self.assertEqual(self.store.ingest([self.event(900)],1000),1)

    def test_alert_dedup_and_recovery(self):
        self.store.ingest([self.event(rebuffer_ms=1200) for _ in range(35)],1000)
        self.store.evaluate(1000)
        self.store.evaluate(1001)
        self.assertEqual(len(self.store.snapshot(1001)['alerts']),1)
        self.assertEqual(self.store.snapshot(1001)['alerts'][0]['status'],'firing')
        self.store.ingest([self.event(1070,rebuffer_ms=10) for _ in range(35)],1070)
        self.store.evaluate(1070)
        self.assertEqual(self.store.snapshot(1070)['alerts'][0]['status'],'resolved')

    def test_small_sample_does_not_page(self):
        self.store.ingest([self.event(rebuffer_ms=9000)],1000)
        self.store.evaluate(1000)
        self.assertFalse(self.store.snapshot(1000)['alerts'])

    def test_baseline_flags_spike(self):
        for i in range(12):
            self.store.ingest([self.event(1000+i,rebuffer_ms=50) for _ in range(35)],1000+i)
            self.store.evaluate(1000+i)
        self.store.ingest([self.event(1080,rebuffer_ms=1000) for _ in range(35)],1080)
        self.assertTrue(self.store.evaluate(1080)[0]['anomaly'])

    def test_projection_replay_overwrites(self):
        row = dict(window_start=1000,stream='s',region='r',cdn='c',samples=40,
                   startup_ms=20000,bitrate_kbps=100000,play_ms=400000,rebuffer_ms=4000,cdn_latency_ms=1000,errors=1)
        self.store.publish_gold([row]); self.store.publish_gold([row])
        self.assertEqual(self.store.snapshot(1000)['groups'][0]['samples'],40)

    def test_batch_idempotent(self):
        self.store.ingest([self.event() for _ in range(50)],1000)
        self.store.batch(); self.store.batch()
        rows = self.store.snapshot(1000)['daily']
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['samples'],50)

    def test_contract(self):
        for kw in ({'error':1},{'startup_ms':float('nan')},{'rebuffer_ms':11000},{'schema_version':2},{'schema_version':True}):
            with self.assertRaises(ValueError):
                validate(self.event(**kw))

    def test_nonfinite_event_is_quarantined_without_losing_valid_batch(self):
        self.assertEqual(self.store.ingest([self.event(startup_ms=float('nan')),self.event()],1000),1)
        self.assertEqual(self.store.snapshot(1000)['counts']['quarantine'],1)

    def test_empty_projection_does_not_report_fresh_ingestion(self):
        self.store.publish_gold([])
        self.assertTrue(self.store.snapshot(1000)['stale'])

    def test_stale_source(self):
        self.assertTrue(self.store.snapshot(1000)['stale'])
        self.store.ingest([self.event()],1000)
        self.assertFalse(self.store.snapshot(1005)['stale'])
        self.assertTrue(self.store.snapshot(1020)['stale'])

    def gold_row(self, window_start, rebuffer_ms=0.0):
        return dict(window_start=window_start,stream='live-sports',region='us-east',cdn='cdn-b',
                    samples=40,startup_ms=40000.0,bitrate_kbps=200000.0,play_ms=400000.0,
                    rebuffer_ms=rebuffer_ms,cdn_latency_ms=2000.0,errors=0,max_event_time=window_start+9)

    def test_kpi_window_follows_event_time_under_processing_lag(self):
        # Spark publishes windows ~90 s after the events; a wall-clock window would be empty.
        self.store.publish_gold([self.gold_row(1000,rebuffer_ms=40000.0)])
        snap = self.store.snapshot(1100)
        self.assertEqual(snap['groups'][0]['samples'],40)
        self.store.evaluate(1100)
        self.assertEqual(self.store.snapshot(1100)['alerts'][0]['status'],'firing')

    def test_kpi_window_drains_when_pipeline_stalls(self):
        self.store.publish_gold([self.gold_row(1000)])
        self.assertEqual(self.store.snapshot(1500)['groups'],[])

    def test_distributed_stale_threshold_tolerates_slow_batches(self):
        import time
        store = Store(Path(self.temp.name)/'external.db',stale_after=45)
        store.publish_gold([self.gold_row(1000)])
        now = time.time()
        self.assertFalse(store.snapshot(now+20)['stale'])
        self.assertTrue(store.snapshot(now+50)['stale'])


    def test_prune_bounds_storage_but_keeps_recent_data(self):
        self.store.ingest([self.event(1000)],1000)
        self.store.ingest([self.event(4000)],4000)
        removed = self.store.prune(now=4000,raw_minutes=30)
        snap = self.store.snapshot(4000)
        self.assertEqual(removed,2)  # the old bronze and silver rows only
        self.assertEqual(snap['counts']['bronze'],1)
        self.assertEqual(snap['counts']['silver'],1)
        self.assertEqual(snap['counts']['gold'],2)  # gold kept for 48 h
        self.assertEqual(self.store.prune(now=1000+49*3600,raw_minutes=30),4)


if __name__ == '__main__':
    unittest.main()
