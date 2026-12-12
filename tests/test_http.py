import json
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path


class HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        with socket.socket() as s:
            s.bind(('127.0.0.1',0))
            cls.port = s.getsockname()[1]
        cls.url = f'http://127.0.0.1:{cls.port}'
        cls.process = subprocess.Popen([sys.executable,'-m','streamscope.cli','serve','--port',str(cls.port),
                                       '--db',str(Path(cls.temp.name)/'http.db')],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        for _ in range(50):
            try:
                with urllib.request.urlopen(cls.url+'/health',timeout=1) as r:
                    if r.status==200:
                        return
            except (urllib.error.URLError,TimeoutError):
                time.sleep(.1)
        cls.process.terminate(); cls.process.wait(timeout=10)
        raise RuntimeError(cls.process.stderr.read().decode())

    @classmethod
    def tearDownClass(cls):
        cls.process.terminate(); cls.process.wait(timeout=10)
        cls.process.stderr.close()
        cls.temp.cleanup()

    def test_live_api_metrics_and_control(self):
        with urllib.request.urlopen(self.url+'/api/state') as r:
            state = json.load(r)
        self.assertFalse(state['stale'])
        self.assertGreater(state['counts']['silver'],0)
        with urllib.request.urlopen(self.url+'/metrics') as r:
            metrics = r.read().decode()
        self.assertIn('streamscope_event_age_seconds',metrics)
        self.assertIn('streamscope_playback_events_per_second',metrics)
        req = urllib.request.Request(self.url+'/api/incident',method='POST')
        with urllib.request.urlopen(req) as r:
            self.assertTrue(json.load(r)['ok'])
        with urllib.request.urlopen(self.url+'/api/state') as r:
            self.assertGreater(json.load(r)['incident_until'],time.time())

    def test_cross_origin_write_is_rejected(self):
        req = urllib.request.Request(self.url+'/api/incident',method='POST',headers={'Origin':'https://example.com'})
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req)
        self.assertEqual(ctx.exception.code,403)
